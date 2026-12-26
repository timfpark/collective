//! Bottom-up merged Merkle DAG path-rewrite engine, edit trie construction,
//! ancestor decode/re-encode loop, target mutation application, and
//! transaction-scoped remote-fetch staging.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::pin::pin;
use std::sync::Arc;

use collective_object::{
    Cid, DecodedObject, EncodedObject, ObjectError, ObjectRef, decode_object_for_ref,
};
use collective_runtime::{Either, select_biased};
use collective_storage::LocalStoreError;

use crate::host::{
    CachePolicy, Host, ObjectEncryption, RawSource, ReadCancel, ReadError, ReadState,
    ReadTelemetry, StepError, dedup_cids, map_local_decode_error, map_local_publish_decode_error,
    push_unique_object, sum_object_bytes,
};
use crate::peer::validate_cid_verifiable;

use super::types::{
    DagEditCodec, DagEditOutcome, DagMutation, DagPathEdit, EditError, EditOptions, EncodedNodeSpec,
};

enum EditTrieNode<K, E> {
    Target(DagMutation<E>),
    Interior(BTreeMap<K, EditTrieNode<K, E>>),
}

fn build_edit_trie<K: Ord, E>(
    edits: Vec<DagPathEdit<K, E>>,
) -> Result<EditTrieNode<K, E>, EditError<E>> {
    let mut root: Option<EditTrieNode<K, E>> = None;

    for edit in edits {
        if edit.path.is_empty() {
            if matches!(edit.mutation, DagMutation::Remove) {
                return Err(EditError::CannotRemoveRoot);
            }
            if root.is_some() {
                return Err(EditError::ConflictingPaths);
            }
            root = Some(EditTrieNode::Target(edit.mutation));
            continue;
        }

        let current_root = root.get_or_insert_with(|| EditTrieNode::Interior(BTreeMap::new()));
        let mut cursor = current_root;
        let mut segments = edit.path.into_iter().peekable();

        while let Some(seg) = segments.next() {
            let is_last = segments.peek().is_none();
            let children = match cursor {
                EditTrieNode::Interior(map) => map,
                EditTrieNode::Target(_) => return Err(EditError::ConflictingPaths),
            };

            if is_last {
                if children.contains_key(&seg) {
                    return Err(EditError::ConflictingPaths);
                }
                children.insert(seg, EditTrieNode::Target(edit.mutation));
                break;
            }

            if matches!(children.get(&seg), Some(EditTrieNode::Target(_))) {
                return Err(EditError::ConflictingPaths);
            }
            cursor = children
                .entry(seg)
                .or_insert_with(|| EditTrieNode::Interior(BTreeMap::new()));
        }
    }

    Ok(root.expect("caller checks edits is non-empty before building edit trie"))
}

struct AncestorFrame<K, N, E> {
    depth: usize,
    parent_key: Option<K>,
    old_ref: ObjectRef,
    node: N,
    remaining_children: VecDeque<(K, EditTrieNode<K, E>)>,
    changed_any: bool,
}

impl Host {
    pub(super) async fn edit_dag_inner<K, C>(
        &self,
        root_ref: &ObjectRef,
        edits: Vec<DagPathEdit<K, C::Error>>,
        codec: &mut C,
        options: &EditOptions,
        cancel: &ReadCancel,
    ) -> Result<DagEditOutcome, EditError<C::Error>>
    where
        K: Ord + Clone + fmt::Debug,
        C: DagEditCodec<K>,
    {
        if self.is_shut_down() {
            return Err(EditError::ShutDown);
        }
        validate_cid_verifiable(root_ref.cid(), self.config.policy)?;

        let mut state = ReadState::default();
        if edits.is_empty() {
            return Err(EditError::NoOpEdit {
                root_cid: root_ref.cid().clone(),
                read_telemetry: state.telemetry,
            });
        }

        let trie = build_edit_trie(edits)?;
        let default_encryption = options.encryption.unwrap_or(if root_ref.is_keyed() {
            ObjectEncryption::Keyed
        } else {
            ObjectEncryption::Public
        });

        // For offline edits (the default), serialize reading R1 together with
        // writing R2 under the storage write gate so concurrent failing
        // publishes (rollbacks) or retirements cannot invalidate R1 or delete
        // copied sibling objects mid-edit. (Remote-fetching edits cannot hold
        // the gate during network reads because `cache_remote_arc` acquires it.)
        let held_write_permit = if !options.allow_remote_fetch {
            Some(
                self.acquire_edit_write_permit(cancel, state.telemetry)
                    .await?,
            )
        } else {
            None
        };

        let mut pending_objects: Vec<EncodedObject> = Vec::new();
        let mut pending_cids: BTreeSet<Cid> = BTreeSet::new();
        let mut replacement_support: BTreeMap<Cid, BTreeSet<Cid>> = BTreeMap::new();
        let mut external_refs_to_verify: Vec<ObjectRef> = Vec::new();
        let mut observed_r1_links: BTreeMap<Cid, Vec<Cid>> = BTreeMap::new();
        let mut staged_remote = StagedRemoteObjects::default();

        let new_root_ref = match trie {
            EditTrieNode::Target(mutation) => match self
                .apply_target_mutation(
                    0,
                    root_ref.cid(),
                    Some(root_ref),
                    mutation,
                    default_encryption,
                    options,
                    cancel,
                    &mut state,
                    &mut pending_objects,
                    &mut pending_cids,
                    &mut replacement_support,
                    &mut external_refs_to_verify,
                    &mut observed_r1_links,
                    &mut staged_remote,
                )
                .await?
            {
                TargetOutcome::Unchanged => root_ref.clone(),
                TargetOutcome::Updated(r) => r,
                TargetOutcome::Removed => return Err(EditError::CannotRemoveRoot),
            },
            EditTrieNode::Interior(root_children) => {
                let root_node = self
                    .decode_edit_ancestor(
                        0,
                        root_ref,
                        codec,
                        options,
                        cancel,
                        &mut state,
                        &mut observed_r1_links,
                        &mut staged_remote,
                    )
                    .await?;
                let mut active_cids: BTreeSet<Cid> = [root_ref.cid().clone()].into_iter().collect();
                let mut stack: Vec<AncestorFrame<K, C::Node, C::Error>> = vec![AncestorFrame {
                    depth: 0,
                    parent_key: None,
                    old_ref: root_ref.clone(),
                    node: root_node,
                    remaining_children: root_children.into_iter().collect(),
                    changed_any: false,
                }];

                loop {
                    let next_child = stack
                        .last_mut()
                        .expect("ancestor stack is non-empty")
                        .remaining_children
                        .pop_front();

                    if let Some((key, child_trie)) = next_child {
                        let (parent_depth, parent_cid, old_child_ref) = {
                            let top = stack.last().expect("ancestor stack is non-empty");
                            (
                                top.depth,
                                top.old_ref.cid().clone(),
                                codec.child_ref(&top.node, &key).cloned(),
                            )
                        };
                        let child_depth = parent_depth.saturating_add(1);

                        match child_trie {
                            EditTrieNode::Interior(grand_children) => {
                                let Some(child_ref) = old_child_ref else {
                                    return Err(EditError::MissingPathSegment {
                                        depth: parent_depth,
                                        cid: parent_cid,
                                        read_telemetry: state.telemetry,
                                    });
                                };
                                if !active_cids.insert(child_ref.cid().clone()) {
                                    return Err(EditError::Read {
                                        depth: child_depth,
                                        source: ReadError::Object {
                                            cid: child_ref.cid().clone(),
                                            source: ObjectError::MalformedEncoding {
                                                detail: "Merkle DAG edit encountered a cycle",
                                            },
                                            telemetry: state.telemetry,
                                        },
                                    });
                                }
                                let child_node = self
                                    .decode_edit_ancestor(
                                        child_depth,
                                        &child_ref,
                                        codec,
                                        options,
                                        cancel,
                                        &mut state,
                                        &mut observed_r1_links,
                                        &mut staged_remote,
                                    )
                                    .await?;
                                stack.push(AncestorFrame {
                                    depth: child_depth,
                                    parent_key: Some(key),
                                    old_ref: child_ref,
                                    node: child_node,
                                    remaining_children: grand_children.into_iter().collect(),
                                    changed_any: false,
                                });
                            }
                            EditTrieNode::Target(mutation) => {
                                if matches!(mutation, DagMutation::Remove)
                                    && old_child_ref.is_none()
                                {
                                    return Err(EditError::MissingPathSegment {
                                        depth: parent_depth,
                                        cid: parent_cid,
                                        read_telemetry: state.telemetry,
                                    });
                                }
                                let outcome = self
                                    .apply_target_mutation(
                                        child_depth,
                                        &parent_cid,
                                        old_child_ref.as_ref(),
                                        mutation,
                                        default_encryption,
                                        options,
                                        cancel,
                                        &mut state,
                                        &mut pending_objects,
                                        &mut pending_cids,
                                        &mut replacement_support,
                                        &mut external_refs_to_verify,
                                        &mut observed_r1_links,
                                        &mut staged_remote,
                                    )
                                    .await?;
                                let top = stack.last_mut().expect("ancestor stack is non-empty");
                                match outcome {
                                    TargetOutcome::Unchanged => {}
                                    TargetOutcome::Updated(new_child_ref) => {
                                        codec
                                            .set_child(
                                                parent_depth,
                                                &mut top.node,
                                                key,
                                                Some(new_child_ref),
                                            )
                                            .map_err(|error| EditError::Callback {
                                                depth: parent_depth,
                                                cid: parent_cid,
                                                error,
                                                read_telemetry: state.telemetry,
                                            })?;
                                        top.changed_any = true;
                                    }
                                    TargetOutcome::Removed => {
                                        codec
                                            .set_child(parent_depth, &mut top.node, key, None)
                                            .map_err(|error| EditError::Callback {
                                                depth: parent_depth,
                                                cid: parent_cid,
                                                error,
                                                read_telemetry: state.telemetry,
                                            })?;
                                        top.changed_any = true;
                                    }
                                }
                            }
                        }
                    } else {
                        let finished = stack.pop().expect("ancestor stack is non-empty");
                        active_cids.remove(finished.old_ref.cid());

                        let finished_ref = if !finished.changed_any {
                            finished.old_ref.clone()
                        } else {
                            let spec = match codec.encode_node(finished.depth, &finished.node) {
                                Ok(spec) => spec,
                                Err(StepError::InvalidObject(err)) => {
                                    return Err(EditError::Object(err));
                                }
                                Err(StepError::Application(error)) => {
                                    return Err(EditError::Callback {
                                        depth: finished.depth,
                                        cid: finished.old_ref.cid().clone(),
                                        error,
                                        read_telemetry: state.telemetry,
                                    });
                                }
                            };
                            let node_enc = spec.encryption.unwrap_or(default_encryption);
                            let (enc, new_ref) = self.encode_object(
                                &spec.links,
                                &spec.payload,
                                spec.compression,
                                node_enc,
                            )?;
                            if new_ref == finished.old_ref {
                                finished.old_ref.clone()
                            } else {
                                push_unique_object(&mut pending_objects, &mut pending_cids, enc);
                                new_ref
                            }
                        };

                        if let Some(parent) = stack.last_mut() {
                            if finished_ref != finished.old_ref {
                                let parent_key = finished
                                    .parent_key
                                    .expect("non-root frame must have parent_key");
                                let parent_cid = parent.old_ref.cid().clone();
                                codec
                                    .set_child(
                                        parent.depth,
                                        &mut parent.node,
                                        parent_key,
                                        Some(finished_ref),
                                    )
                                    .map_err(|error| EditError::Callback {
                                        depth: parent.depth,
                                        cid: parent_cid,
                                        error,
                                        read_telemetry: state.telemetry,
                                    })?;
                                parent.changed_any = true;
                            }
                        } else {
                            break finished_ref;
                        }
                    }
                }
            }
        };

        // ADR 0008 Edit Cost: reject no-op edits where R2.cid() == R1.cid()
        // before mutating LocalStore.
        if new_root_ref.cid() == root_ref.cid() {
            return Err(EditError::NoOpEdit {
                root_cid: root_ref.cid().clone(),
                read_telemetry: state.telemetry,
            });
        }

        if cancel.is_cancelled() {
            return Err(if self.is_shut_down() {
                EditError::ShutDown
            } else {
                EditError::Read {
                    depth: 0,
                    source: ReadError::Cancelled {
                        telemetry: state.telemetry,
                    },
                }
            });
        }

        // Reuse the offline write permit or acquire it now for remote-assisted
        // edits so verification, changed-object computation, writes, pinning,
        // and flush run atomically under the storage write gate.
        let _write_permit = match held_write_permit {
            Some(permit) => permit,
            None => {
                self.acquire_edit_write_permit(cancel, state.telemetry)
                    .await?
            }
        };
        if self.is_shut_down() {
            return Err(EditError::ShutDown);
        }

        // Verify any pre-existing LocalStore or transaction-staged ObjectRefs
        // installed via ReplaceRef under the write gate (checking
        // pending_objects and staged_remote first in case another edit in the
        // same batch created or remotely fetched that object).
        for ext_ref in &external_refs_to_verify {
            if let Some(pending_obj) = pending_objects
                .iter()
                .find(|obj| obj.cid() == ext_ref.cid())
            {
                decode_object_for_ref(
                    ext_ref,
                    pending_obj.raw_bytes(),
                    &self.config.bounds,
                    self.config.policy,
                )?;
                continue;
            }
            if let Some(staged_bytes) = staged_remote.get(ext_ref.cid()) {
                decode_object_for_ref(
                    ext_ref,
                    staged_bytes,
                    &self.config.bounds,
                    self.config.policy,
                )?;
                continue;
            }
            let raw = match select_biased(
                pin!(cancel.cancelled()),
                pin!(self.store.get_object(ext_ref.cid())),
            )
            .await
            {
                Either::First(()) => {
                    return Err(if self.is_shut_down() {
                        EditError::ShutDown
                    } else {
                        EditError::Read {
                            depth: 0,
                            source: ReadError::Cancelled {
                                telemetry: state.telemetry,
                            },
                        }
                    });
                }
                Either::Second(Ok(raw)) => raw,
                Either::Second(Err(LocalStoreError::UnavailableLocally)) => {
                    return Err(EditError::UnavailableNewObject {
                        cid: ext_ref.cid().clone(),
                    });
                }
                Either::Second(Err(err)) => return Err(EditError::LocalStore(err)),
            };
            decode_object_for_ref(ext_ref, &raw, &self.config.bounds, self.config.policy)
                .map_err(map_local_publish_decode_error)?;
        }

        // Compute typed changed-object diff (`Objects(R2) \ Objects(R1)`)
        // without scanning untouched sibling subtrees in LocalStore, while
        // requiring verified size and reachability for every newly introduced
        // subtree before writing or pinning.
        let (diff, reachable_pending, newly_verified_links) = self
            .compute_changed_dag_objects(
                root_ref.cid(),
                new_root_ref.cid(),
                &pending_objects,
                &replacement_support,
                &observed_r1_links,
                &staged_remote,
                options,
                cancel,
                state.telemetry,
            )
            .await?;

        let mut objects_to_write: Vec<EncodedObject> = Vec::new();
        let mut write_seen: BTreeSet<Cid> = BTreeSet::new();
        for obj in pending_objects {
            if reachable_pending.contains(obj.cid()) {
                push_unique_object(&mut objects_to_write, &mut write_seen, obj);
            }
        }

        let published_envelope = match &options.access_envelope {
            None => None,
            Some(spec) => {
                let (encoded_env, published_env) =
                    self.encode_access_envelope(&new_root_ref, spec)?;
                push_unique_object(&mut objects_to_write, &mut write_seen, encoded_env);
                Some(published_env)
            }
        };

        let pin_roots = options.pin_roots.unwrap_or(self.config.pin_published_roots);
        let mut roots_to_pin: Vec<Cid> = Vec::new();
        if pin_roots {
            roots_to_pin.push(new_root_ref.cid().clone());
            if let Some(env) = &published_envelope {
                roots_to_pin.push(env.cid.clone());
            }
        }
        let roots_to_pin = dedup_cids(roots_to_pin);

        // Final cancellation/shutdown check before mutating LocalStore.
        if self.is_shut_down() {
            return Err(EditError::ShutDown);
        }
        if cancel.is_cancelled() {
            return Err(EditError::Read {
                depth: 0,
                source: ReadError::Cancelled {
                    telemetry: state.telemetry,
                },
            });
        }

        let objects_written = objects_to_write.len();
        let bytes_written = sum_object_bytes(&objects_to_write);
        self.write_pin_cache_and_flush_locked(
            &objects_to_write,
            &roots_to_pin,
            staged_remote.cache_entries(),
        )
        .await?;

        // Record observed R1 links and any newly verified local subtree links
        // into the host's reachability index after durable flush succeeds.
        if !observed_r1_links.is_empty() || !newly_verified_links.is_empty() {
            let mut extra_entries: Vec<(Cid, Arc<[Cid]>)> =
                Vec::with_capacity(observed_r1_links.len() + newly_verified_links.len());
            for (cid, links) in observed_r1_links {
                extra_entries.push((cid, Arc::from(links)));
            }
            extra_entries.extend(newly_verified_links);
            self.record_verified_links_batch(extra_entries);
        }

        Ok(DagEditOutcome {
            previous_root_ref: root_ref.clone(),
            root_ref: new_root_ref,
            access_envelope: published_envelope,
            diff,
            objects_written,
            bytes_written,
            read_telemetry: state.telemetry,
        })
    }

    async fn resolve_edit_raw_object(
        &self,
        cid: &Cid,
        allow_remote_fetch: bool,
        staged_remote: &StagedRemoteObjects,
        cancel: &ReadCancel,
        state: &mut ReadState,
    ) -> Result<EditRawSource, ReadError> {
        if cancel.is_cancelled() {
            return Err(ReadError::Cancelled {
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
        if let Some(raw_bytes) = staged_remote.get(cid) {
            // Reusing bytes fetched remotely earlier in this edit transaction
            // avoids a redundant peer fetch without consulting LocalStore, so
            // do not count it as a LocalStore hit.
            return Ok(EditRawSource::Staged(Arc::clone(raw_bytes)));
        }
        if allow_remote_fetch {
            return match self.resolve_raw_object(cid, cancel, state).await? {
                RawSource::Local(raw) => Ok(EditRawSource::Local(raw)),
                RawSource::Remote(raw) => Ok(EditRawSource::Remote(Arc::from(raw.as_ref()))),
            };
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
                Ok(EditRawSource::Local(raw_bytes))
            }
            Err(LocalStoreError::UnavailableLocally) => Err(ReadError::UnavailableLocally {
                cid: cid.clone(),
                telemetry: state.telemetry,
            }),
            Err(source) => Err(ReadError::LocalStore {
                cid: cid.clone(),
                source,
                telemetry: state.telemetry,
            }),
        }
    }

    async fn acquire_edit_write_permit<E>(
        &self,
        cancel: &ReadCancel,
        telemetry: ReadTelemetry,
    ) -> Result<collective_runtime::SemaphorePermit<'_>, EditError<E>> {
        let permit = match select_biased(
            pin!(cancel.cancelled()),
            pin!(self.storage_write_gate.acquire()),
        )
        .await
        {
            Either::First(()) | Either::Second(Err(_)) => {
                return Err(if self.is_shut_down() {
                    EditError::ShutDown
                } else {
                    EditError::Read {
                        depth: 0,
                        source: ReadError::Cancelled { telemetry },
                    }
                });
            }
            Either::Second(Ok(permit)) => permit,
        };
        if self.is_shut_down() {
            return Err(EditError::ShutDown);
        }
        Ok(permit)
    }

    #[allow(clippy::too_many_arguments)]
    async fn decode_edit_ancestor<K, C>(
        &self,
        depth: usize,
        reference: &ObjectRef,
        codec: &mut C,
        options: &EditOptions,
        cancel: &ReadCancel,
        state: &mut ReadState,
        observed_r1_links: &mut BTreeMap<Cid, Vec<Cid>>,
        staged_remote: &mut StagedRemoteObjects,
    ) -> Result<C::Node, EditError<C::Error>>
    where
        C: DagEditCodec<K>,
    {
        let cid = reference.cid();
        let raw = self
            .resolve_edit_raw_object(
                cid,
                options.allow_remote_fetch,
                staged_remote,
                cancel,
                state,
            )
            .await
            .map_err(|source| EditError::Read { depth, source })?;
        let (decoded, remote_bytes) = match raw {
            EditRawSource::Local(raw_bytes) => {
                let decoded = decode_object_for_ref(
                    reference,
                    &raw_bytes,
                    &self.config.bounds,
                    self.config.policy,
                )
                .map_err(|source| EditError::Read {
                    depth,
                    source: map_local_decode_error(cid, source, state.telemetry),
                })?;
                (decoded, None)
            }
            EditRawSource::Remote(raw_bytes) => {
                let decoded = decode_object_for_ref(
                    reference,
                    &raw_bytes,
                    &self.config.bounds,
                    self.config.policy,
                )
                .map_err(|source| EditError::Read {
                    depth,
                    source: ReadError::Object {
                        cid: cid.clone(),
                        source,
                        telemetry: state.telemetry,
                    },
                })?;
                (decoded, Some(raw_bytes))
            }
            EditRawSource::Staged(raw_bytes) => {
                let decoded = decode_object_for_ref(
                    reference,
                    &raw_bytes,
                    &self.config.bounds,
                    self.config.policy,
                )
                .map_err(|source| EditError::Read {
                    depth,
                    source: ReadError::Object {
                        cid: cid.clone(),
                        source,
                        telemetry: state.telemetry,
                    },
                })?;
                (decoded, None)
            }
        };

        let verified_links = decoded.links().to_vec();
        match codec.decode_node(depth, reference, decoded) {
            Ok(node) => {
                observed_r1_links.insert(cid.clone(), verified_links);
                if let Some(raw_bytes) = remote_bytes {
                    staged_remote.stage(cid.clone(), raw_bytes, self.config.cache_policy);
                }
                Ok(node)
            }
            Err(StepError::InvalidObject(source)) => Err(EditError::Read {
                depth,
                source: ReadError::Object {
                    cid: cid.clone(),
                    source,
                    telemetry: state.telemetry,
                },
            }),
            Err(StepError::Application(error)) => Err(EditError::Callback {
                depth,
                cid: cid.clone(),
                error,
                read_telemetry: state.telemetry,
            }),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn apply_target_mutation<E>(
        &self,
        depth: usize,
        context_cid: &Cid,
        old_ref: Option<&ObjectRef>,
        mutation: DagMutation<E>,
        default_encryption: ObjectEncryption,
        options: &EditOptions,
        cancel: &ReadCancel,
        state: &mut ReadState,
        pending_objects: &mut Vec<EncodedObject>,
        pending_cids: &mut BTreeSet<Cid>,
        replacement_support: &mut BTreeMap<Cid, BTreeSet<Cid>>,
        external_refs_to_verify: &mut Vec<ObjectRef>,
        observed_r1_links: &mut BTreeMap<Cid, Vec<Cid>>,
        staged_remote: &mut StagedRemoteObjects,
    ) -> Result<TargetOutcome, EditError<E>> {
        match mutation {
            DagMutation::Remove => Ok(TargetOutcome::Removed),
            DagMutation::ReplaceRef {
                new_ref,
                new_objects,
            } => {
                validate_cid_verifiable(new_ref.cid(), self.config.policy)?;
                let validated = self.dedup_and_validate_objects(new_objects)?;
                if let Some(target_obj) = validated
                    .iter()
                    .find(|obj| obj.cid() == new_ref.cid())
                    .or_else(|| {
                        pending_objects
                            .iter()
                            .find(|obj| obj.cid() == new_ref.cid())
                    })
                {
                    decode_object_for_ref(
                        &new_ref,
                        target_obj.raw_bytes(),
                        &self.config.bounds,
                        self.config.policy,
                    )?;
                } else if let Some(staged_bytes) = staged_remote.get(new_ref.cid()) {
                    decode_object_for_ref(
                        &new_ref,
                        staged_bytes,
                        &self.config.bounds,
                        self.config.policy,
                    )?;
                } else if old_ref != Some(&new_ref) {
                    external_refs_to_verify.push(new_ref.clone());
                }
                // Always retain validated supporting objects in pending_objects
                // and associate them with `new_ref.cid()` even when the
                // reference itself is unchanged: a wholly unchanged batch is
                // still rejected as NoOpEdit before writing, while a mixed
                // batch can supply missing reachable objects strictly beneath
                // `new_ref` without scanning unrelated siblings.
                if !validated.is_empty() {
                    let support_set = replacement_support
                        .entry(new_ref.cid().clone())
                        .or_default();
                    for obj in validated {
                        support_set.insert(obj.cid().clone());
                        push_unique_object(pending_objects, pending_cids, obj);
                    }
                }
                if old_ref == Some(&new_ref) {
                    return Ok(TargetOutcome::Unchanged);
                }
                Ok(TargetOutcome::Updated(new_ref))
            }
            DagMutation::PutSpec(spec) => {
                let encoded = self
                    .encode_spec_if_changed(
                        old_ref,
                        None,
                        spec,
                        default_encryption,
                        options.reencrypt_unchanged,
                        staged_remote,
                        cancel,
                        state,
                    )
                    .await?;
                match encoded {
                    None => Ok(TargetOutcome::Unchanged),
                    Some((obj, new_ref)) => {
                        push_unique_object(pending_objects, pending_cids, obj);
                        Ok(TargetOutcome::Updated(new_ref))
                    }
                }
            }
            DagMutation::Transform(transform) => {
                let (old_decoded, remote_bytes) = if let Some(existing_ref) = old_ref {
                    let cid = existing_ref.cid();
                    let raw = self
                        .resolve_edit_raw_object(
                            cid,
                            options.allow_remote_fetch,
                            staged_remote,
                            cancel,
                            state,
                        )
                        .await
                        .map_err(|source| EditError::Read { depth, source })?;
                    match raw {
                        EditRawSource::Local(raw_bytes) => {
                            let decoded = decode_object_for_ref(
                                existing_ref,
                                &raw_bytes,
                                &self.config.bounds,
                                self.config.policy,
                            )
                            .map_err(|source| EditError::Read {
                                depth,
                                source: map_local_decode_error(cid, source, state.telemetry),
                            })?;
                            (Some(decoded), None)
                        }
                        EditRawSource::Remote(raw_bytes) => {
                            let decoded = decode_object_for_ref(
                                existing_ref,
                                &raw_bytes,
                                &self.config.bounds,
                                self.config.policy,
                            )
                            .map_err(|source| EditError::Read {
                                depth,
                                source: ReadError::Object {
                                    cid: cid.clone(),
                                    source,
                                    telemetry: state.telemetry,
                                },
                            })?;
                            (Some(decoded), Some(raw_bytes))
                        }
                        EditRawSource::Staged(raw_bytes) => {
                            let decoded = decode_object_for_ref(
                                existing_ref,
                                &raw_bytes,
                                &self.config.bounds,
                                self.config.policy,
                            )
                            .map_err(|source| EditError::Read {
                                depth,
                                source: ReadError::Object {
                                    cid: cid.clone(),
                                    source,
                                    telemetry: state.telemetry,
                                },
                            })?;
                            (Some(decoded), None)
                        }
                    }
                } else {
                    (None, None)
                };

                let arg = match (old_ref, old_decoded.as_ref()) {
                    (Some(r), Some(d)) => {
                        observed_r1_links.insert(r.cid().clone(), d.links().to_vec());
                        Some((r, d))
                    }
                    _ => None,
                };
                let result = transform(arg);

                match result {
                    Ok(opt_spec) => {
                        if let (Some(existing_ref), Some(raw_bytes)) = (old_ref, remote_bytes) {
                            staged_remote.stage(
                                existing_ref.cid().clone(),
                                raw_bytes,
                                self.config.cache_policy,
                            );
                        }
                        match opt_spec {
                            None => {
                                if old_ref.is_some() {
                                    Ok(TargetOutcome::Removed)
                                } else {
                                    Ok(TargetOutcome::Unchanged)
                                }
                            }
                            Some(spec) => {
                                let encoded = self
                                    .encode_spec_if_changed(
                                        old_ref,
                                        old_decoded.as_ref(),
                                        spec,
                                        default_encryption,
                                        options.reencrypt_unchanged,
                                        staged_remote,
                                        cancel,
                                        state,
                                    )
                                    .await?;
                                match encoded {
                                    None => Ok(TargetOutcome::Unchanged),
                                    Some((obj, new_ref)) => {
                                        push_unique_object(pending_objects, pending_cids, obj);
                                        Ok(TargetOutcome::Updated(new_ref))
                                    }
                                }
                            }
                        }
                    }
                    Err(StepError::InvalidObject(source)) => {
                        let cid = old_ref.map_or_else(|| context_cid.clone(), |r| r.cid().clone());
                        Err(EditError::Read {
                            depth,
                            source: ReadError::Object {
                                cid,
                                source,
                                telemetry: state.telemetry,
                            },
                        })
                    }
                    Err(StepError::Application(error)) => {
                        let cid = old_ref.map_or_else(|| context_cid.clone(), |r| r.cid().clone());
                        Err(EditError::Callback {
                            depth,
                            cid,
                            error,
                            read_telemetry: state.telemetry,
                        })
                    }
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn encode_spec_if_changed<E>(
        &self,
        old_ref: Option<&ObjectRef>,
        old_decoded: Option<&DecodedObject>,
        spec: EncodedNodeSpec,
        default_encryption: ObjectEncryption,
        reencrypt_unchanged: bool,
        staged_remote: &StagedRemoteObjects,
        cancel: &ReadCancel,
        state: &ReadState,
    ) -> Result<Option<(EncodedObject, ObjectRef)>, EditError<E>> {
        let target_enc = spec.encryption.unwrap_or(default_encryption);
        match target_enc {
            ObjectEncryption::Public => {
                let (obj, new_ref) = self.encode_object(
                    &spec.links,
                    &spec.payload,
                    spec.compression,
                    ObjectEncryption::Public,
                )?;
                if old_ref == Some(&new_ref) {
                    Ok(None)
                } else {
                    Ok(Some((obj, new_ref)))
                }
            }
            ObjectEncryption::Keyed => {
                if !reencrypt_unchanged
                    && let Some(existing_ref) = old_ref
                    && existing_ref.is_keyed()
                {
                    if let Some(decoded) = old_decoded {
                        if decoded.links() == spec.links.as_slice()
                            && decoded.entity_bytes() == spec.payload.as_slice()
                            && decoded.codec_header().compression() == spec.compression
                        {
                            return Ok(None);
                        }
                    } else if let Some(staged_bytes) = staged_remote.get(existing_ref.cid()) {
                        // Consult verified transaction-local bytes fetched
                        // earlier in this batch (0 additional peer bytes) so
                        // shared keyed leaves detect logical no-ops without
                        // prematurely mutating LocalStore.
                        if let Ok(decoded) = decode_object_for_ref(
                            existing_ref,
                            staged_bytes,
                            &self.config.bounds,
                            self.config.policy,
                        ) && decoded.links() == spec.links.as_slice()
                            && decoded.entity_bytes() == spec.payload.as_slice()
                            && decoded.codec_header().compression() == spec.compression
                        {
                            return Ok(None);
                        }
                    } else {
                        // Strictly local check (0 peer bytes): if the existing
                        // keyed object is retained locally and matches
                        // identically, preserve its existing ObjectRef so a
                        // logical no-op is detected without re-encrypting.
                        let local = match select_biased(
                            pin!(cancel.cancelled()),
                            pin!(self.store.get_object(existing_ref.cid())),
                        )
                        .await
                        {
                            Either::First(()) => {
                                return Err(EditError::Read {
                                    depth: 0,
                                    source: ReadError::Cancelled {
                                        telemetry: state.telemetry,
                                    },
                                });
                            }
                            Either::Second(res) => res,
                        };
                        match local {
                            Ok(raw_bytes) => {
                                match decode_object_for_ref(
                                    existing_ref,
                                    &raw_bytes,
                                    &self.config.bounds,
                                    self.config.policy,
                                ) {
                                    Ok(decoded) => {
                                        if decoded.links() == spec.links.as_slice()
                                            && decoded.entity_bytes() == spec.payload.as_slice()
                                            && decoded.codec_header().compression()
                                                == spec.compression
                                        {
                                            return Ok(None);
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
                            Err(LocalStoreError::UnavailableLocally) => {}
                            Err(err) => return Err(EditError::LocalStore(err)),
                        }
                    }
                }
                let (obj, new_ref) = self.encode_object(
                    &spec.links,
                    &spec.payload,
                    spec.compression,
                    ObjectEncryption::Keyed,
                )?;
                Ok(Some((obj, new_ref)))
            }
        }
    }
}

enum EditRawSource {
    Local(Arc<[u8]>),
    Remote(Arc<[u8]>),
    Staged(Arc<[u8]>),
}

#[derive(Default)]
pub(super) struct StagedRemoteObjects {
    by_cid: BTreeMap<Cid, Arc<[u8]>>,
    cache_entries: Vec<(Cid, Arc<[u8]>)>,
}

impl StagedRemoteObjects {
    pub(super) fn get(&self, cid: &Cid) -> Option<&Arc<[u8]>> {
        self.by_cid.get(cid)
    }

    fn stage(&mut self, cid: Cid, raw_bytes: Arc<[u8]>, cache_policy: CachePolicy) {
        if self.by_cid.contains_key(&cid) {
            return;
        }
        if cache_policy != CachePolicy::Disabled {
            self.cache_entries
                .push((cid.clone(), Arc::clone(&raw_bytes)));
        }
        self.by_cid.insert(cid, raw_bytes);
    }

    fn cache_entries(&self) -> &[(Cid, Arc<[u8]>)] {
        &self.cache_entries
    }
}

enum TargetOutcome {
    Unchanged,
    Updated(ObjectRef),
    Removed,
}
