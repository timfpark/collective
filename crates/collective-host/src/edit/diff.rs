//! Exact and uncertain `Objects(R2) \ Objects(R1)` reachability diff
//! accounting and newly-introduced subtree verification for DAG edits.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::pin::pin;
use std::sync::Arc;

use collective_object::{Cid, EncodedObject, ObjectError, verify_and_decode_envelope};
use collective_runtime::{Either, select_biased};
use collective_storage::LocalStoreError;

use crate::host::{Host, ReadCancel, ReadError, ReadTelemetry};
use crate::peer::validate_cid_verifiable;

use super::engine::StagedRemoteObjects;
use super::types::{EditDiff, EditError, EditOptions};

impl Host {
    /// Compute typed diff accounting for `Objects(R2) \ Objects(R1)` using
    /// caller-supplied [`EditOptions::previous_root_members`] or the host's
    /// maintained in-memory verified reachability index (never scanning
    /// untouched sibling subtrees in `LocalStore`), strictly verify every
    /// newly introduced object's bytes and envelope, and determine all
    /// `pending_objects` reachable from `R2`.
    ///
    /// Returns `(diff, reachable_pending_cids, newly_verified_local_links)`.
    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    pub(super) async fn compute_changed_dag_objects<E>(
        &self,
        r1_cid: &Cid,
        r2_cid: &Cid,
        pending_objects: &[EncodedObject],
        replacement_support: &BTreeMap<Cid, BTreeSet<Cid>>,
        observed_r1_links: &BTreeMap<Cid, Vec<Cid>>,
        staged_remote: &StagedRemoteObjects,
        options: &EditOptions,
        cancel: &ReadCancel,
        telemetry: ReadTelemetry,
    ) -> Result<(EditDiff, BTreeSet<Cid>, Vec<(Cid, Arc<[Cid]>)>), EditError<E>> {
        enum R1Lookup<'a> {
            Exact(Cow<'a, BTreeSet<Cid>>),
            CompleteLazy {
                observed_direct: BTreeSet<Cid>,
            },
            Partial {
                known_partial: BTreeSet<Cid>,
                incomplete_at: Cid,
            },
        }

        impl R1Lookup<'_> {
            fn contains(
                &mut self,
                cid: &Cid,
                r1_cid: &Cid,
                observed_r1_links: &BTreeMap<Cid, Vec<Cid>>,
                reachability: &std::sync::Mutex<crate::host::ReachabilityIndex>,
            ) -> bool {
                match self {
                    Self::Exact(set) => set.contains(cid),
                    Self::CompleteLazy { observed_direct } => {
                        if observed_direct.contains(cid) {
                            return true;
                        }
                        let mut idx = reachability
                            .lock()
                            .expect("host reachability lock poisoned");
                        if !idx.contains_cid(cid) {
                            // Since R1 is complete in `verified_links`
                            // (`Objects(R1) ⊆ verified_links`), any CID absent
                            // from `verified_links` cannot belong to Objects(R1).
                            return false;
                        }
                        match idx.collect_members(r1_cid, observed_r1_links) {
                            Ok(full_set) => {
                                let present = full_set.contains(cid);
                                *self = Self::Exact(Cow::Owned(full_set));
                                present
                            }
                            Err((known_partial, incomplete_at)) => {
                                let present = known_partial.contains(cid);
                                *self = Self::Partial {
                                    known_partial,
                                    incomplete_at,
                                };
                                present
                            }
                        }
                    }
                    Self::Partial { known_partial, .. } => known_partial.contains(cid),
                }
            }

            fn incomplete_at(&self) -> Option<&Cid> {
                match self {
                    Self::Exact(_) | Self::CompleteLazy { .. } => None,
                    Self::Partial { incomplete_at, .. } => Some(incomplete_at),
                }
            }
        }

        let pending_by_cid: BTreeMap<Cid, &EncodedObject> = pending_objects
            .iter()
            .map(|obj| (obj.cid().clone(), obj))
            .collect();

        // If the edit targeted the root directly (`path = []`) without
        // decoding R1, inspect R1's own local envelope (strictly R1 itself,
        // never any sibling) when R1 is not yet indexed so direct-child root
        // promotions (e.g. R1 -> branch_b) are recognized as belonging to R1.
        let mut r1_links_view: Cow<'_, BTreeMap<Cid, Vec<Cid>>> = Cow::Borrowed(observed_r1_links);
        if options.previous_root_members.is_none() && !observed_r1_links.contains_key(r1_cid) {
            let r1_already_indexed = self
                .reachability
                .lock()
                .expect("host reachability lock poisoned")
                .contains_cid(r1_cid);
            if !r1_already_indexed {
                if let Some(staged_raw) = staged_remote.get(r1_cid) {
                    if let Ok(env) = verify_and_decode_envelope(
                        r1_cid,
                        staged_raw,
                        &self.config.bounds,
                        self.config.policy,
                    ) {
                        r1_links_view
                            .to_mut()
                            .insert(r1_cid.clone(), env.links().to_vec());
                    }
                } else {
                    match select_biased(
                        pin!(cancel.cancelled()),
                        pin!(self.store.get_object(r1_cid)),
                    )
                    .await
                    {
                        Either::First(()) => {
                            return Err(if self.is_shut_down() {
                                EditError::ShutDown
                            } else {
                                EditError::Read {
                                    depth: 0,
                                    source: ReadError::Cancelled { telemetry },
                                }
                            });
                        }
                        Either::Second(Ok(raw)) => match verify_and_decode_envelope(
                            r1_cid,
                            &raw,
                            &self.config.bounds,
                            self.config.policy,
                        ) {
                            Ok(env) => {
                                r1_links_view
                                    .to_mut()
                                    .insert(r1_cid.clone(), env.links().to_vec());
                            }
                            Err(ObjectError::CidMismatch { expected, actual }) => {
                                return Err(EditError::LocalStore(
                                    LocalStoreError::CorruptLocalData(format!(
                                        "local object CID mismatch: expected {expected}, actual {actual}"
                                    )),
                                ));
                            }
                            Err(_) => {}
                        },
                        Either::Second(Err(LocalStoreError::UnavailableLocally)) => {}
                        Either::Second(Err(err)) => return Err(EditError::LocalStore(err)),
                    }
                }
            }
        }
        let observed_r1_links = r1_links_view.as_ref();

        // 1. Establish Objects(R1) membership strictly without scanning
        //    untouched sibling subtrees in LocalStore.
        let mut r1_lookup = if let Some(supplied) = options.previous_root_members.as_deref() {
            if !supplied.contains(r1_cid) {
                return Err(EditError::InvalidPreviousEditionMembers {
                    missing_cid: r1_cid.clone(),
                });
            }
            for (anc_cid, links) in observed_r1_links {
                if !supplied.contains(anc_cid) {
                    return Err(EditError::InvalidPreviousEditionMembers {
                        missing_cid: anc_cid.clone(),
                    });
                }
                for link in links {
                    if !supplied.contains(link) {
                        return Err(EditError::InvalidPreviousEditionMembers {
                            missing_cid: link.clone(),
                        });
                    }
                }
            }
            R1Lookup::Exact(Cow::Borrowed(supplied))
        } else {
            let mut idx = self
                .reachability
                .lock()
                .expect("host reachability lock poisoned");
            if idx.is_complete(r1_cid) {
                let mut observed_direct: BTreeSet<Cid> = BTreeSet::new();
                observed_direct.insert(r1_cid.clone());
                for (anc_cid, links) in observed_r1_links {
                    observed_direct.insert(anc_cid.clone());
                    for link in links {
                        observed_direct.insert(link.clone());
                    }
                }
                R1Lookup::CompleteLazy { observed_direct }
            } else {
                match idx.collect_members(r1_cid, observed_r1_links) {
                    Ok(full_set) => R1Lookup::Exact(Cow::Owned(full_set)),
                    Err((known_partial, incomplete_at)) => R1Lookup::Partial {
                        known_partial,
                        incomplete_at,
                    },
                }
            }
        };

        // 2. Walk R2 stopping strictly at any CID in Objects(R1) (since by
        //    Merkle immutability every descendant of c ∈ Objects(R1) is also
        //    in Objects(R1)). Every newly introduced CID must have verified
        //    size and supported envelope; unavailable, unverifiable, unknown,
        //    or malformed newly introduced objects fail closed before writing.
        let mut new_cids_set: BTreeSet<Cid> = BTreeSet::new();
        let mut new_bytes: u64 = 0;
        let mut r2_queue: VecDeque<Cid> = VecDeque::new();
        let mut newly_verified_links: Vec<(Cid, Arc<[Cid]>)> = Vec::new();

        if !r1_lookup.contains(r2_cid, r1_cid, observed_r1_links, &self.reachability) {
            new_cids_set.insert(r2_cid.clone());
            r2_queue.push_back(r2_cid.clone());
        }

        while let Some(cid) = r2_queue.pop_front() {
            if let Some(pending_obj) = pending_by_cid.get(&cid) {
                new_bytes = new_bytes.saturating_add(pending_obj.raw_bytes().len() as u64);
                let envelope = verify_and_decode_envelope(
                    &cid,
                    pending_obj.raw_bytes(),
                    &self.config.bounds,
                    self.config.policy,
                )?;
                for link in envelope.links() {
                    if !r1_lookup.contains(link, r1_cid, observed_r1_links, &self.reachability)
                        && new_cids_set.insert(link.clone())
                    {
                        r2_queue.push_back(link.clone());
                    }
                }
            } else if let Some(staged_raw) = staged_remote.get(&cid) {
                validate_cid_verifiable(&cid, self.config.policy)?;
                let envelope = verify_and_decode_envelope(
                    &cid,
                    staged_raw,
                    &self.config.bounds,
                    self.config.policy,
                )?;
                new_bytes = new_bytes.saturating_add(staged_raw.len() as u64);
                newly_verified_links.push((cid.clone(), Arc::from(envelope.links())));
                for link in envelope.links() {
                    if !r1_lookup.contains(link, r1_cid, observed_r1_links, &self.reachability)
                        && new_cids_set.insert(link.clone())
                    {
                        r2_queue.push_back(link.clone());
                    }
                }
            } else {
                validate_cid_verifiable(&cid, self.config.policy)?;
                let raw = match select_biased(
                    pin!(cancel.cancelled()),
                    pin!(self.store.get_object(&cid)),
                )
                .await
                {
                    Either::First(()) => {
                        return Err(if self.is_shut_down() {
                            EditError::ShutDown
                        } else {
                            EditError::Read {
                                depth: 0,
                                source: ReadError::Cancelled { telemetry },
                            }
                        });
                    }
                    Either::Second(Ok(bytes)) => bytes,
                    Either::Second(Err(LocalStoreError::UnavailableLocally)) => {
                        return Err(EditError::UnavailableNewObject { cid: cid.clone() });
                    }
                    Either::Second(Err(err)) => return Err(EditError::LocalStore(err)),
                };
                let envelope = match verify_and_decode_envelope(
                    &cid,
                    &raw,
                    &self.config.bounds,
                    self.config.policy,
                ) {
                    Ok(envelope) => envelope,
                    Err(ObjectError::CidMismatch { expected, actual }) => {
                        return Err(EditError::LocalStore(LocalStoreError::CorruptLocalData(
                            format!(
                                "local object CID mismatch: expected {expected}, actual {actual}"
                            ),
                        )));
                    }
                    Err(source) => return Err(EditError::Object(source)),
                };
                new_bytes = new_bytes.saturating_add(raw.len() as u64);
                newly_verified_links.push((cid.clone(), Arc::from(envelope.links())));
                for link in envelope.links() {
                    if !r1_lookup.contains(link, r1_cid, observed_r1_links, &self.reachability)
                        && new_cids_set.insert(link.clone())
                    {
                        r2_queue.push_back(link.clone());
                    }
                }
            }
        }

        let diff = match r1_lookup.incomplete_at() {
            None => EditDiff::Exact {
                new_cids: new_cids_set.iter().cloned().collect(),
                new_bytes,
            },
            Some(_) if new_cids_set.is_empty() => EditDiff::Exact {
                new_cids: Vec::new(),
                new_bytes: 0,
            },
            Some(incomplete_at) => {
                if options.require_exact_diff {
                    return Err(EditError::IncompletePreviousEdition {
                        at: incomplete_at.clone(),
                    });
                }
                EditDiff::Uncertain {
                    candidate_new_cids: new_cids_set.iter().cloned().collect(),
                    candidate_new_bytes: new_bytes,
                    incomplete_at: incomplete_at.clone(),
                }
            }
        };

        // 3. Determine all objects in `pending_by_cid` reachable from `r2_cid`
        //    without stopping at `r1_cids` (so shard `ReplaceRef::new_objects`
        //    or cross-branch deduplicated leaves absent from LocalStore are
        //    still persisted), while NEVER reading unrelated unchanged
        //    subtrees from `LocalStore`.
        //
        //    Phase 1 walks strictly path-local in-memory edges from `r2_cid`
        //    (`pending_by_cid ∪ observed_r1_links ∪ newly_verified_links`),
        //    discovering all direct edit objects and confirming which
        //    `ReplaceRef` roots are reachable from `r2_cid`.
        //
        //    Phase 2 runs only for reached `ReplaceRef` roots that still have
        //    unfound supporting objects, constraining any fallback
        //    `LocalStore` reads strictly to those replacement subtrees.
        let reachable_pending = if pending_by_cid.keys().all(|cid| new_cids_set.contains(cid)) {
            pending_by_cid.keys().cloned().collect()
        } else {
            let mut verified_links_map: BTreeMap<Cid, Arc<[Cid]>> = newly_verified_links
                .iter()
                .map(|(cid, links)| (cid.clone(), Arc::clone(links)))
                .collect();

            let mut found: BTreeSet<Cid> = BTreeSet::new();
            let mut visited_paths: BTreeSet<Cid> = BTreeSet::new();
            let mut path_queue: VecDeque<Cid> = VecDeque::new();
            visited_paths.insert(r2_cid.clone());
            path_queue.push_back(r2_cid.clone());

            // Phase 1: strictly path-local in-memory traversal (zero
            // LocalStore reads and zero expansion of untouched siblings).
            while let Some(cid) = path_queue.pop_front() {
                if let Some(pending_obj) = pending_by_cid.get(&cid) {
                    found.insert(cid.clone());
                    let envelope = verify_and_decode_envelope(
                        &cid,
                        pending_obj.raw_bytes(),
                        &self.config.bounds,
                        self.config.policy,
                    )?;
                    for link in envelope.links() {
                        if visited_paths.insert(link.clone()) {
                            path_queue.push_back(link.clone());
                        }
                    }
                } else if let Some(links) = observed_r1_links.get(&cid) {
                    for link in links {
                        if visited_paths.insert(link.clone()) {
                            path_queue.push_back(link.clone());
                        }
                    }
                } else if let Some(links) = verified_links_map.get(&cid) {
                    for link in links.iter() {
                        if visited_paths.insert(link.clone()) {
                            path_queue.push_back(link.clone());
                        }
                    }
                }
            }

            // Phase 2: scoped discovery strictly beneath reached ReplaceRef
            // roots whose supplied supporting objects were not already found
            // in Phase 1. Always exhausts in-memory edges before reading an
            // unindexed node from LocalStore, and never touches unrelated
            // unchanged siblings of R2.
            if found.len() < pending_by_cid.len() {
                for (rep_root_cid, rep_supporting) in replacement_support {
                    if !visited_paths.contains(rep_root_cid)
                        || rep_supporting.iter().all(|cid| found.contains(cid))
                    {
                        continue;
                    }

                    let mut sub_visited: BTreeSet<Cid> = BTreeSet::new();
                    let mut sub_mem_queue: VecDeque<Cid> = VecDeque::new();
                    let mut sub_store_frontier: VecDeque<Cid> = VecDeque::new();
                    sub_visited.insert(rep_root_cid.clone());
                    sub_mem_queue.push_back(rep_root_cid.clone());

                    loop {
                        while let Some(cid) = sub_mem_queue.pop_front() {
                            if let Some(pending_obj) = pending_by_cid.get(&cid) {
                                found.insert(cid.clone());
                                if rep_supporting.iter().all(|c| found.contains(c)) {
                                    break;
                                }
                                let envelope = verify_and_decode_envelope(
                                    &cid,
                                    pending_obj.raw_bytes(),
                                    &self.config.bounds,
                                    self.config.policy,
                                )?;
                                for link in envelope.links() {
                                    if sub_visited.insert(link.clone()) {
                                        sub_mem_queue.push_back(link.clone());
                                    }
                                }
                            } else if let Some(links) = observed_r1_links.get(&cid) {
                                for link in links {
                                    if sub_visited.insert(link.clone()) {
                                        sub_mem_queue.push_back(link.clone());
                                    }
                                }
                            } else if let Some(links) = verified_links_map.get(&cid) {
                                for link in links.iter() {
                                    if sub_visited.insert(link.clone()) {
                                        sub_mem_queue.push_back(link.clone());
                                    }
                                }
                            } else if let Some(staged_raw) = staged_remote.get(&cid) {
                                if let Ok(envelope) = verify_and_decode_envelope(
                                    &cid,
                                    staged_raw,
                                    &self.config.bounds,
                                    self.config.policy,
                                ) {
                                    for link in envelope.links() {
                                        if sub_visited.insert(link.clone()) {
                                            sub_mem_queue.push_back(link.clone());
                                        }
                                    }
                                }
                            } else {
                                let cached_links = self
                                    .reachability
                                    .lock()
                                    .expect("host reachability lock poisoned")
                                    .links_of(&cid)
                                    .map(|links| links.to_vec());
                                if let Some(links) = cached_links {
                                    for link in links {
                                        if sub_visited.insert(link.clone()) {
                                            sub_mem_queue.push_back(link);
                                        }
                                    }
                                } else {
                                    sub_store_frontier.push_back(cid);
                                }
                            }
                        }

                        if rep_supporting.iter().all(|c| found.contains(c)) {
                            break;
                        }

                        let Some(cid) = sub_store_frontier.pop_front() else {
                            break;
                        };
                        if validate_cid_verifiable(&cid, self.config.policy).is_err() {
                            continue;
                        }
                        let raw = match select_biased(
                            pin!(cancel.cancelled()),
                            pin!(self.store.get_object(&cid)),
                        )
                        .await
                        {
                            Either::First(()) => {
                                return Err(if self.is_shut_down() {
                                    EditError::ShutDown
                                } else {
                                    EditError::Read {
                                        depth: 0,
                                        source: ReadError::Cancelled { telemetry },
                                    }
                                });
                            }
                            Either::Second(Ok(bytes)) => bytes,
                            Either::Second(Err(LocalStoreError::UnavailableLocally)) => continue,
                            Either::Second(Err(err)) => return Err(EditError::LocalStore(err)),
                        };
                        match verify_and_decode_envelope(
                            &cid,
                            &raw,
                            &self.config.bounds,
                            self.config.policy,
                        ) {
                            Ok(envelope) => {
                                let links_arc: Arc<[Cid]> = Arc::from(envelope.links());
                                newly_verified_links.push((cid.clone(), Arc::clone(&links_arc)));
                                verified_links_map.insert(cid.clone(), Arc::clone(&links_arc));
                                for link in links_arc.iter() {
                                    if sub_visited.insert(link.clone()) {
                                        sub_mem_queue.push_back(link.clone());
                                    }
                                }
                            }
                            Err(ObjectError::CidMismatch { expected, actual }) => {
                                return Err(EditError::LocalStore(
                                    LocalStoreError::CorruptLocalData(format!(
                                        "local object CID mismatch: expected {expected}, actual {actual}"
                                    )),
                                ));
                            }
                            Err(_) => {}
                        }
                    }
                }
            }
            found
        };

        Ok((diff, reachable_pending, newly_verified_links))
    }
}
