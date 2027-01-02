//! Dataset fixture construction, initial edition publishing, deterministic
//! reader workload scheduling, read attempt execution, and Opening Speed
//! accumulation.

use std::collections::{BTreeMap, VecDeque};
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use collective_host::{
    DagTraversalError, DraftAccessGrantResolver, Host, PublishAccessEnvelope, ReadError,
    ReadTelemetry,
};
use collective_object::{Cid, ObjectKey, ObjectRef};
use collective_runtime::{
    CancellationToken, Clock, DeterministicRng, DurationNs, Either, InstantNs, TaskGroup,
    select_biased,
};
use collective_sim::{HostId, HostState, OutboundWireCounter, SimLocalStore, Simulator};
use collective_storage::LocalStoreError;
use sha2::{Digest, Sha256};

use crate::config::{
    CollectionSpec, DatasetSpec, FixturePublishMode, ReadTarget, ScenarioManifest, TargetSelection,
};
use crate::dag_workload::{
    publish_synthetic_dag, read_dag_leaf_via_envelope_with_cancel, read_dag_leaf_with_cancel,
};
use crate::fixture::{
    BookDraft, CollectionDraft, CollectionPublishOptions, PublishedCollection, publish_collection,
    read_page_via_envelope_with_cancel, read_page_with_cancel,
};
use crate::stage2::{ActiveEdition, LogicalLeafEntry, Stage2Observer};

use super::lifecycle::resolve_dag_leaf_path;
use super::wire::WireScope;
use super::{RunError, record_fatal};

// ---------------------------------------------------------------------------
// Deterministic Stage 1 library collection fixture builder & dataset publishing
// ---------------------------------------------------------------------------

pub(super) struct BuiltFixture {
    pub(super) draft: CollectionDraft,
    pub(super) expected_pages: BTreeMap<(String, u64), Vec<u8>>,
}

pub(super) fn build_collection_fixture(collection: &CollectionSpec) -> BuiltFixture {
    let mut draft = CollectionDraft::new();
    let mut expected_pages = BTreeMap::new();

    for book_spec in &collection.books {
        let mut book_draft = BookDraft::new(book_spec.title.clone());
        for page_num in 1..=book_spec.page_count {
            let content =
                generate_deterministic_page(&book_spec.title, page_num, book_spec.page_bytes);
            expected_pages.insert((book_spec.title.clone(), page_num), content.clone());
            book_draft = book_draft.with_page(page_num, content);
        }
        for (&page_num, text) in &book_spec.explicit_pages {
            let content = text.as_bytes().to_vec();
            expected_pages.insert((book_spec.title.clone(), page_num), content.clone());
            book_draft = book_draft.with_page(page_num, content);
        }
        draft = draft.with_book(book_draft);
    }

    BuiltFixture {
        draft,
        expected_pages,
    }
}

fn generate_deterministic_page(book_title: &str, page_number: u64, page_bytes: usize) -> Vec<u8> {
    let header = format!("Collective Archive | Book: {book_title} | Page: {page_number} | ");
    let mut out = Vec::with_capacity(page_bytes);
    let header_bytes = header.as_bytes();
    if header_bytes.len() >= page_bytes {
        out.extend_from_slice(&header_bytes[..page_bytes]);
        return out;
    }
    out.extend_from_slice(header_bytes);

    let mut block_idx: u64 = 0;
    while out.len() < page_bytes {
        let mut hasher = Sha256::new();
        hasher.update(b"collective-sim-cli:fixture-page:v1\0");
        hasher.update((book_title.len() as u64).to_le_bytes());
        hasher.update(book_title.as_bytes());
        hasher.update(page_number.to_le_bytes());
        hasher.update(block_idx.to_le_bytes());
        let digest = hasher.finalize();
        for byte in digest {
            if out.len() >= page_bytes {
                break;
            }
            // Printable lowercase hex characters keep auto-generated pages valid UTF-8.
            const HEX: &[u8; 16] = b"0123456789abcdef";
            out.push(HEX[(byte >> 4) as usize]);
            if out.len() < page_bytes {
                out.push(HEX[(byte & 0x0f) as usize]);
            }
        }
        block_idx = block_idx.saturating_add(1);
    }
    out
}

/// Build and publish the initial dataset (Collection or generic synthetic DAG)
/// at `t = 0` on `primary_pub` before starting background replication tasks.
pub(super) fn publish_initial_dataset(
    manifest: &ScenarioManifest,
    sim: &mut Simulator,
    first_leaf: usize,
    primary_pub: &Arc<Host>,
    primary_store: &SimLocalStore,
    envelope_recipient_keys: Option<&Vec<ObjectKey>>,
    envelope_resolvers: Option<&Arc<BTreeMap<usize, Arc<DraftAccessGrantResolver>>>>,
) -> Result<(ActiveEdition, Option<CollectionReadTruth>), RunError> {
    let primary_pub_idx = manifest.dataset.publisher_hosts()[0];
    match &manifest.dataset {
        DatasetSpec::Collection(col_spec) => {
            let fixture = build_collection_fixture(col_spec);
            let publish_options = match col_spec.publish_mode {
                FixturePublishMode::Public => CollectionPublishOptions::public(),
                FixturePublishMode::Keyed | FixturePublishMode::KeyedEnvelope => {
                    let envelope = (col_spec.publish_mode == FixturePublishMode::KeyedEnvelope)
                        .then(|| {
                            PublishAccessEnvelope::for_draft_recipients(
                                envelope_recipient_keys
                                    .expect("keyed_envelope keys created")
                                    .clone(),
                            )
                        });
                    CollectionPublishOptions::keyed(
                        primary_pub.rng_source().crypto_stream("library-publish"),
                        envelope,
                    )
                }
            }
            .with_page_compression(col_spec.page_compression)
            .with_pin_roots(col_spec.pin_published_roots);
            let draft_for_pub = fixture.draft.clone();
            let pub_host = Arc::clone(primary_pub);
            let published: PublishedCollection = sim
                .block_on(async move {
                    publish_collection(&pub_host, &draft_for_pub, publish_options).await
                })?
                .map_err(|err| {
                    RunError::new(format!(
                        "primary publisher host-{primary_pub_idx} failed to publish collection: {err}"
                    ))
                })?;

            let mut leaf_entries = Vec::new();
            let mut leaf_position = 0usize;
            let root_cid = published.root_ref.cid().clone();
            for (book_title, pages) in &published.page_refs {
                let book_cid = published
                    .book_refs
                    .get(book_title)
                    .expect("published book ref exists")
                    .cid()
                    .clone();
                for (&page_num, obj_ref) in pages {
                    let byte_len = fixture
                        .expected_pages
                        .get(&(book_title.clone(), page_num))
                        .map_or(0, |b| b.len() as u64);
                    leaf_entries.push(LogicalLeafEntry {
                        cid: obj_ref.cid().clone(),
                        leaf_position,
                        revision: 0,
                        logical_bytes: byte_len,
                        path_cids: vec![root_cid.clone(), book_cid.clone(), obj_ref.cid().clone()],
                    });
                    leaf_position = leaf_position.saturating_add(1);
                }
            }
            let envelope_cid = published.access_envelope.as_ref().map(|e| e.cid.clone());
            let mut member_cids = primary_store.durable_object_cids();
            if let Some(env_cid) = &envelope_cid {
                member_cids.remove(env_cid);
            }

            let read_root = match (envelope_resolvers, &published.access_envelope) {
                (Some(resolvers), Some(env)) => ReadRootHandle::ViaEnvelope {
                    envelope_cid: env.cid.clone(),
                    resolvers: Arc::clone(resolvers),
                },
                _ => ReadRootHandle::Direct(published.root_ref.clone()),
            };

            let truth = CollectionReadTruth {
                expected_pages: Arc::new(fixture.expected_pages),
                expected_root_cid: published.root_ref.cid().clone(),
                expected_book_cids: Arc::new(
                    published
                        .book_refs
                        .iter()
                        .map(|(k, v)| (k.clone(), v.cid().clone()))
                        .collect(),
                ),
                expected_page_cids: Arc::new(
                    published
                        .page_refs
                        .iter()
                        .flat_map(|(book, pages)| {
                            pages.iter().map(move |(&num, obj_ref)| {
                                ((book.clone(), num), obj_ref.cid().clone())
                            })
                        })
                        .collect(),
                ),
                read_root,
            };

            let edition = ActiveEdition {
                edition_index: 0,
                root_ref: published.root_ref,
                envelope_cid,
                leaf_entries,
                leaf_paths: Vec::new(),
                leaf_payloads: Vec::new(),
                member_cids,
                retired: false,
                in_u_corpus: true,
            };
            Ok((edition, Some(truth)))
        }
        DatasetSpec::Dag(dag_spec) => {
            let mut size_rng = sim.scenario_rng().derive_chacha("dag-workload-gen");
            let env_spec = envelope_recipient_keys
                .map(|keys| PublishAccessEnvelope::for_draft_recipients(keys.clone()));
            let pub_host = Arc::clone(primary_pub);
            let spec_clone = dag_spec.clone();
            let published = sim
                .block_on(async move {
                    publish_synthetic_dag(&pub_host, &spec_clone, &mut size_rng, env_spec, first_leaf)
                        .await
                })?
                .map_err(|err| {
                    RunError::new(format!(
                        "primary publisher host-{primary_pub_idx} failed to publish synthetic DAG: {err}"
                    ))
                })?;

            let mut branch_cache = BTreeMap::new();
            let mut leaf_entries = Vec::with_capacity(published.leaf_refs.len());
            for (pos, (r, p)) in published
                .leaf_refs
                .iter()
                .zip(published.leaf_payloads.iter())
                .enumerate()
            {
                let (resolved_ref, path_cids) = resolve_dag_leaf_path(
                    primary_store,
                    None,
                    &published.root_ref,
                    &published.leaf_paths[pos],
                    None,
                    &mut branch_cache,
                )?;
                if resolved_ref != *r || path_cids.len() != dag_spec.depth + 1 {
                    return Err(RunError::new(format!(
                        "internal error: synthetic DAG occurrence {pos} resolved to mismatched leaf ref or path length"
                    )));
                }
                leaf_entries.push(LogicalLeafEntry {
                    cid: r.cid().clone(),
                    leaf_position: first_leaf + pos,
                    revision: 0,
                    logical_bytes: p.len() as u64,
                    path_cids,
                });
            }

            let edition = ActiveEdition {
                edition_index: 0,
                root_ref: published.root_ref,
                envelope_cid: published.access_envelope.map(|e| e.cid),
                leaf_entries,
                leaf_paths: published.leaf_paths,
                leaf_payloads: published.leaf_payloads,
                member_cids: published.member_cids,
                retired: false,
                in_u_corpus: true,
            };
            Ok((edition, None))
        }
    }
}

// ---------------------------------------------------------------------------
// Scheduled workload item & completion tracking
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub(super) struct ScheduledRead {
    pub(super) at_ns: u64,
    pub(super) seq: u64,
    pub(super) reader_index: usize,
    pub(super) target: ReadTarget,
    pub(super) eligible: bool,
}

#[derive(Clone, Debug)]
pub(super) enum ReadAttemptOutcome {
    Verified {
        plaintext_bytes: u64,
        remote_fetches: u64,
        content_matches_truth: bool,
        cids_match_truth: bool,
        corrupt_rejections: u64,
    },
    Failed {
        remote_fetches: u64,
        corrupt_rejections: u64,
        local_corrupt: bool,
    },
}

#[derive(Clone, Debug)]
pub(super) struct CompletedReadEvent {
    pub(super) seq: u64,
    pub(super) eligible: bool,
    pub(super) ttfp_ns: u64,
    pub(super) wire_bytes: u64,
    pub(super) outcome: ReadAttemptOutcome,
}

/// One eligible logical read, independent of how many peer calls it took.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct ReadReceipt {
    pub seq: u64,
    pub elapsed_ns: u64,
    pub wire_bytes: u64,
    pub verified: bool,
}

#[derive(Default)]
pub(super) struct OpeningSpeedAccumulator {
    pub(super) receipts: Option<Vec<ReadReceipt>>,
    pub(super) eligible_read_attempts: u64,
    pub(super) verified_complete_reads: u64,
    pub(super) completed_remote_reads: u64,
    pub(super) local_only_reads: u64,
    pub(super) corrupt_rejections: u64,
    pub(super) corrupt_accepted_from_reads: u64,
    pub(super) ttfp_samples_ns: Vec<u64>,
    pub(super) total_honest_read_wire_bytes: u64,
    pub(super) verified_useful_read_bytes: u64,
    pub(super) total_remote_fetches: u64,
    pub(super) pending_eligible_reads: usize,
}

impl OpeningSpeedAccumulator {
    pub(super) fn record_completed(&mut self, ev: CompletedReadEvent) {
        // Enforce ADR 0008's zero-tolerance integrity invariant on EVERY honest
        // read, including warmup and end-of-run tail reads excluded from
        // Opening Speed metric aggregation.
        let integrity_ok = match &ev.outcome {
            ReadAttemptOutcome::Verified {
                content_matches_truth,
                cids_match_truth,
                ..
            } => {
                if !*content_matches_truth || !*cids_match_truth {
                    self.corrupt_accepted_from_reads =
                        self.corrupt_accepted_from_reads.saturating_add(1);
                    false
                } else {
                    true
                }
            }
            ReadAttemptOutcome::Failed { local_corrupt, .. } => {
                if *local_corrupt {
                    self.corrupt_accepted_from_reads =
                        self.corrupt_accepted_from_reads.saturating_add(1);
                }
                false
            }
        };

        if !ev.eligible {
            return;
        }

        if let Some(receipts) = &mut self.receipts {
            receipts.push(ReadReceipt {
                seq: ev.seq,
                elapsed_ns: ev.ttfp_ns,
                wire_bytes: ev.wire_bytes,
                verified: integrity_ok,
            });
        }

        self.pending_eligible_reads = self.pending_eligible_reads.saturating_sub(1);
        self.total_honest_read_wire_bytes = self
            .total_honest_read_wire_bytes
            .saturating_add(ev.wire_bytes);

        match ev.outcome {
            ReadAttemptOutcome::Verified {
                plaintext_bytes,
                remote_fetches,
                corrupt_rejections,
                ..
            } => {
                self.corrupt_rejections =
                    self.corrupt_rejections.saturating_add(corrupt_rejections);
                self.total_remote_fetches =
                    self.total_remote_fetches.saturating_add(remote_fetches);
                if integrity_ok {
                    self.verified_complete_reads = self.verified_complete_reads.saturating_add(1);
                    self.ttfp_samples_ns.push(ev.ttfp_ns);
                    if remote_fetches > 0 {
                        self.completed_remote_reads = self.completed_remote_reads.saturating_add(1);
                        self.verified_useful_read_bytes = self
                            .verified_useful_read_bytes
                            .saturating_add(plaintext_bytes);
                    } else {
                        self.local_only_reads = self.local_only_reads.saturating_add(1);
                    }
                }
            }
            ReadAttemptOutcome::Failed {
                remote_fetches,
                corrupt_rejections,
                ..
            } => {
                self.corrupt_rejections =
                    self.corrupt_rejections.saturating_add(corrupt_rejections);
                self.total_remote_fetches =
                    self.total_remote_fetches.saturating_add(remote_fetches);
            }
        }
    }
}

pub(super) fn drain_completed_reads(
    completed_queue: &Arc<Mutex<VecDeque<CompletedReadEvent>>>,
    acc: &mut OpeningSpeedAccumulator,
) {
    let drained: Vec<CompletedReadEvent> = {
        let mut q = completed_queue
            .lock()
            .expect("completed read queue lock poisoned");
        q.drain(..).collect()
    };

    for ev in drained {
        acc.record_completed(ev);
    }
}

/// Freeze the ordinary workload stream for paired trials. Explicit requests
/// are numbered before sorting by time, so restore that order first.
pub(crate) fn seeded_requests(
    manifest: &ScenarioManifest,
    seed: u64,
) -> Vec<crate::config::ExplicitReadRequest> {
    let (mut items, _, _) = materialize_workload(manifest, &Simulator::with_seed(seed));
    items.sort_by_key(|item| item.seq);
    items
        .into_iter()
        .map(|item| crate::config::ExplicitReadRequest {
            at_ns: item.at_ns,
            reader_host: item.reader_index,
            target: item.target,
        })
        .collect()
}

pub(super) fn materialize_workload(
    manifest: &ScenarioManifest,
    sim: &Simulator,
) -> (Vec<ScheduledRead>, u64, u64) {
    let Some(workload) = &manifest.workload else {
        return (Vec::new(), 0, 0);
    };
    let mut workload_rng = sim.scenario_rng().derive_chacha("workload-schedule");
    let all_targets = manifest.dataset.all_read_targets();
    let mut items = Vec::new();
    let mut seq = 0u64;

    for req in &workload.requests {
        items.push(ScheduledRead {
            at_ns: req.at_ns,
            seq,
            reader_index: req.reader_host,
            target: req.target.clone(),
            eligible: manifest.windows.is_read_eligible(req.at_ns),
        });
        seq = seq.saturating_add(1);
    }

    if let Some(periodic) = &workload.periodic {
        let mut at_ns = periodic.start_ns;
        let mut emitted = 0u64;
        while at_ns <= periodic.end_ns {
            if let Some(limit) = periodic.max_reads
                && emitted >= limit
            {
                break;
            }
            let (reader_index, target_idx) = match periodic.target_selection {
                TargetSelection::RoundRobin => {
                    let r = periodic.reader_hosts[(emitted as usize) % periodic.reader_hosts.len()];
                    let t = (emitted as usize) % all_targets.len();
                    (r, t)
                }
                TargetSelection::SeededRandom => {
                    let r_idx = workload_rng.gen_range_usize(0, periodic.reader_hosts.len());
                    let t_idx = workload_rng.gen_range_usize(0, all_targets.len());
                    (periodic.reader_hosts[r_idx], t_idx)
                }
            };
            items.push(ScheduledRead {
                at_ns,
                seq,
                reader_index,
                target: all_targets[target_idx].clone(),
                eligible: manifest.windows.is_read_eligible(at_ns),
            });
            seq = seq.saturating_add(1);
            emitted = emitted.saturating_add(1);
            match at_ns.checked_add(periodic.interval_ns) {
                Some(next) => at_ns = next,
                None => break,
            }
        }
    }

    if let Some(random) = &workload.random {
        let span = random.end_ns.saturating_sub(random.start_ns);
        for _ in 0..random.count {
            let offset = if span == 0 {
                0
            } else if span == u64::MAX {
                workload_rng.next_u64()
            } else {
                workload_rng.gen_range_u64(0, span + 1)
            };
            let at_ns = random.start_ns.saturating_add(offset);
            let r_idx = workload_rng.gen_range_usize(0, random.reader_hosts.len());
            let t_idx = workload_rng.gen_range_usize(0, all_targets.len());
            items.push(ScheduledRead {
                at_ns,
                seq,
                reader_index: random.reader_hosts[r_idx],
                target: all_targets[t_idx].clone(),
                eligible: manifest.windows.is_read_eligible(at_ns),
            });
            seq = seq.saturating_add(1);
        }
    }

    items.sort_by_key(|item| (item.at_ns, item.seq));

    let t_warm = manifest.windows.t_warm_ns();
    let mut excluded_warmup = 0u64;
    let mut excluded_tail = 0u64;
    for item in &items {
        if !item.eligible {
            if item.at_ns < t_warm {
                excluded_warmup = excluded_warmup.saturating_add(1);
            } else {
                excluded_tail = excluded_tail.saturating_add(1);
            }
        }
    }

    (items, excluded_warmup, excluded_tail)
}

#[derive(Clone)]
pub(super) enum ReadRootHandle {
    Direct(ObjectRef),
    ViaEnvelope {
        envelope_cid: Cid,
        resolvers: Arc<BTreeMap<usize, Arc<DraftAccessGrantResolver>>>,
    },
}

pub(super) enum ReadRootTarget {
    Direct(ObjectRef),
    ViaEnvelope {
        envelope_cid: Cid,
        resolver: Arc<DraftAccessGrantResolver>,
    },
}

impl ReadRootHandle {
    pub(super) fn for_reader(&self, reader_index: usize) -> ReadRootTarget {
        match self {
            Self::Direct(root_ref) => ReadRootTarget::Direct(root_ref.clone()),
            Self::ViaEnvelope {
                envelope_cid,
                resolvers,
            } => ReadRootTarget::ViaEnvelope {
                envelope_cid: envelope_cid.clone(),
                resolver: Arc::clone(
                    resolvers
                        .get(&reader_index)
                        .expect("honest reader must have access envelope resolver"),
                ),
            },
        }
    }
}

pub(super) struct CollectionReadTruth {
    pub(super) expected_pages: Arc<BTreeMap<(String, u64), Vec<u8>>>,
    pub(super) expected_root_cid: Cid,
    pub(super) expected_book_cids: Arc<BTreeMap<String, Cid>>,
    pub(super) expected_page_cids: Arc<BTreeMap<(String, u64), Cid>>,
    pub(super) read_root: ReadRootHandle,
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn execute_read_target(
    reader_host: &Host,
    reader_index: usize,
    target: ReadTarget,
    col_truth: Option<&Arc<CollectionReadTruth>>,
    obs_read: &Stage2Observer,
    env_resolvers: Option<&Arc<BTreeMap<usize, Arc<DraftAccessGrantResolver>>>>,
    attempt_wire: &WireScope,
    read_cancel: CancellationToken,
    local_deadline: Option<(&Arc<dyn Clock>, DurationNs)>,
) -> ReadAttemptOutcome {
    match target {
        ReadTarget::BookPage { book, page } => {
            let truth = col_truth.expect("BookPage target requires Collection dataset");
            let root_target = truth.read_root.for_reader(reader_index);
            let read_result = match &root_target {
                ReadRootTarget::Direct(root_ref) => {
                    let inner_read = pin!(read_page_with_cancel(
                        reader_host,
                        root_ref,
                        &book,
                        page,
                        read_cancel.clone(),
                    ));
                    let mut read_fut = pin!(attempt_wire.wrap(inner_read));
                    if let Some((clock, deadline_dur)) = local_deadline {
                        match select_biased(read_fut.as_mut(), pin!(clock.sleep(deadline_dur)))
                            .await
                        {
                            Either::First(res) => res,
                            Either::Second(()) => {
                                read_cancel.cancel();
                                read_fut.await
                            }
                        }
                    } else {
                        read_fut.await
                    }
                }
                ReadRootTarget::ViaEnvelope {
                    envelope_cid,
                    resolver,
                } => {
                    let inner_read = pin!(read_page_via_envelope_with_cancel(
                        reader_host,
                        envelope_cid,
                        resolver.as_ref(),
                        &book,
                        page,
                        read_cancel.clone(),
                    ));
                    let mut read_fut = pin!(attempt_wire.wrap(inner_read));
                    if let Some((clock, deadline_dur)) = local_deadline {
                        match select_biased(read_fut.as_mut(), pin!(clock.sleep(deadline_dur)))
                            .await
                        {
                            Either::First(res) => res,
                            Either::Second(()) => {
                                read_cancel.cancel();
                                read_fut.await
                            }
                        }
                    } else {
                        read_fut.await
                    }
                }
            };

            match read_result {
                Ok(page_outcome) => {
                    let key = (book.clone(), page);
                    let content_matches_truth = truth
                        .expected_pages
                        .get(&key)
                        .is_some_and(|t| t.as_slice() == page_outcome.bytes());
                    let cids_match_truth = page_outcome.root_cid == truth.expected_root_cid
                        && truth
                            .expected_book_cids
                            .get(&book)
                            .is_some_and(|cid| cid == &page_outcome.book_cid)
                        && truth
                            .expected_page_cids
                            .get(&key)
                            .is_some_and(|cid| cid == &page_outcome.page_cid);
                    ReadAttemptOutcome::Verified {
                        plaintext_bytes: page_outcome.bytes().len() as u64,
                        remote_fetches: page_outcome.telemetry.remote_fetches,
                        content_matches_truth,
                        cids_match_truth,
                        corrupt_rejections: page_outcome.telemetry.corrupt_rejections,
                    }
                }
                Err(err) => {
                    let telemetry: ReadTelemetry = *err.telemetry();
                    let local_corrupt = is_local_corrupt_traversal_error(&err);
                    ReadAttemptOutcome::Failed {
                        remote_fetches: telemetry.remote_fetches,
                        corrupt_rejections: telemetry.corrupt_rejections,
                        local_corrupt,
                    }
                }
            }
        }
        ReadTarget::DagLeaf { leaf_index } => {
            let active_ed = obs_read.latest_edition();
            let path = active_ed.leaf_paths[leaf_index].clone();
            let expected_bytes = active_ed.leaf_payloads[leaf_index].clone();
            let expected_root_cid = active_ed.root_ref.cid().clone();
            let expected_leaf_cid = active_ed.leaf_entries[leaf_index].cid.clone();

            let read_result = match (&active_ed.envelope_cid, env_resolvers) {
                (Some(env_cid), Some(resolvers)) => {
                    let resolver = resolvers
                        .get(&reader_index)
                        .expect("honest reader must have access envelope resolver");
                    let inner_read = pin!(read_dag_leaf_via_envelope_with_cancel(
                        reader_host,
                        env_cid,
                        resolver.as_ref(),
                        &path,
                        read_cancel.clone(),
                    ));
                    let mut read_fut = pin!(attempt_wire.wrap(inner_read));
                    if let Some((clock, deadline_dur)) = local_deadline {
                        match select_biased(read_fut.as_mut(), pin!(clock.sleep(deadline_dur)))
                            .await
                        {
                            Either::First(res) => res,
                            Either::Second(()) => {
                                read_cancel.cancel();
                                read_fut.await
                            }
                        }
                    } else {
                        read_fut.await
                    }
                }
                _ => {
                    let inner_read = pin!(read_dag_leaf_with_cancel(
                        reader_host,
                        &active_ed.root_ref,
                        &path,
                        read_cancel.clone(),
                    ));
                    let mut read_fut = pin!(attempt_wire.wrap(inner_read));
                    if let Some((clock, deadline_dur)) = local_deadline {
                        match select_biased(read_fut.as_mut(), pin!(clock.sleep(deadline_dur)))
                            .await
                        {
                            Either::First(res) => res,
                            Either::Second(()) => {
                                read_cancel.cancel();
                                read_fut.await
                            }
                        }
                    } else {
                        read_fut.await
                    }
                }
            };

            match read_result {
                Ok(leaf_outcome) => {
                    let content_matches_truth =
                        leaf_outcome.bytes.as_slice() == expected_bytes.as_slice();
                    let cids_match_truth = leaf_outcome.root_cid == expected_root_cid
                        && leaf_outcome.leaf_cid == expected_leaf_cid;
                    ReadAttemptOutcome::Verified {
                        plaintext_bytes: leaf_outcome.bytes.len() as u64,
                        remote_fetches: leaf_outcome.telemetry.remote_fetches,
                        content_matches_truth,
                        cids_match_truth,
                        corrupt_rejections: leaf_outcome.telemetry.corrupt_rejections,
                    }
                }
                Err(err) => {
                    let telemetry: ReadTelemetry = *err.telemetry();
                    let local_corrupt = is_local_corrupt_traversal_error(&err);
                    ReadAttemptOutcome::Failed {
                        remote_fetches: telemetry.remote_fetches,
                        corrupt_rejections: telemetry.corrupt_rejections,
                        local_corrupt,
                    }
                }
            }
        }
    }
}

fn is_local_corrupt_traversal_error<E>(err: &DagTraversalError<E>) -> bool {
    matches!(
        err,
        DagTraversalError::Read {
            source: ReadError::LocalStore {
                source: LocalStoreError::CorruptLocalData(_),
                ..
            },
            ..
        } | DagTraversalError::AccessEnvelope(ReadError::LocalStore {
            source: LocalStoreError::CorruptLocalData(_),
            ..
        })
    )
}

struct ActiveReadGuard(Arc<AtomicUsize>);

impl ActiveReadGuard {
    fn acquire(counter: &Arc<AtomicUsize>) -> Self {
        counter.fetch_add(1, Ordering::SeqCst);
        Self(Arc::clone(counter))
    }
}

impl Drop for ActiveReadGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

struct CancelOnDrop(CancellationToken);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

fn current_sleep_token(
    tokens: &Arc<Mutex<BTreeMap<HostId, CancellationToken>>>,
    host_id: HostId,
) -> CancellationToken {
    let mut guard = tokens.lock().expect("sleep tokens lock poisoned");
    guard.entry(host_id).or_default().clone()
}

pub(super) struct ReaderScheduleContext<'a> {
    pub(super) manifest: &'a ScenarioManifest,
    pub(super) honest_ids: &'a [HostId],
    pub(super) honest_hosts: &'a [Arc<Host>],
    pub(super) honest_task_groups: &'a [Arc<TaskGroup>],
    pub(super) collection_truth: Option<CollectionReadTruth>,
    pub(super) observer: &'a Stage2Observer,
    pub(super) envelope_resolvers: Option<&'a Arc<BTreeMap<usize, Arc<DraftAccessGrantResolver>>>>,
    pub(super) completed_queue: &'a Arc<Mutex<VecDeque<CompletedReadEvent>>>,
    pub(super) accumulator: &'a Arc<Mutex<OpeningSpeedAccumulator>>,
    pub(super) active_reads: &'a Arc<AtomicUsize>,
    pub(super) fatal_error: &'a Arc<Mutex<Option<RunError>>>,
    pub(super) tail_cancel: &'a CancellationToken,
    pub(super) departed_tokens: &'a BTreeMap<HostId, CancellationToken>,
    pub(super) sleep_tokens: &'a Arc<Mutex<BTreeMap<HostId, CancellationToken>>>,
    pub(super) has_lifecycle_events: bool,
    pub(super) t_end_ns: u64,
}

/// Materialize the deterministic reader workload and schedule every read
/// action on `sim`, returning `(excluded_warmup_attempts, excluded_tail_attempts)`.
pub(super) fn schedule_reader_workload(
    ctx: ReaderScheduleContext<'_>,
    sim: &mut Simulator,
) -> Result<(u64, u64), RunError> {
    let (scheduled_reads, excluded_warmup_attempts, excluded_tail_attempts) =
        materialize_workload(ctx.manifest, sim);

    let t_read_max = ctx.manifest.windows.read_timeout;
    let collection_truth = ctx.collection_truth.map(Arc::new);
    let has_lifecycle_events = ctx.has_lifecycle_events;
    let t_end_ns = ctx.t_end_ns;

    for item in scheduled_reads {
        let reader_host = Arc::clone(&ctx.honest_hosts[item.reader_index]);
        let reader_index = item.reader_index;
        let reader_id = ctx.honest_ids[reader_index];
        let reader_tasks = Arc::clone(&ctx.honest_task_groups[reader_index]);
        let col_truth = collection_truth.clone();
        let obs_read = ctx.observer.clone();
        let env_resolvers = ctx.envelope_resolvers.cloned();
        let completed_queue = Arc::clone(ctx.completed_queue);
        let accumulator = Arc::clone(ctx.accumulator);
        let active_reads_item = Arc::clone(ctx.active_reads);
        let fatal_reads = Arc::clone(ctx.fatal_error);
        let tail_cancel_child = ctx.tail_cancel.child_token();
        let departed_tok = ctx.departed_tokens[&reader_id].clone();
        let sleep_toks = Arc::clone(ctx.sleep_tokens);

        sim.schedule_action_at(InstantNs::from_nanos(item.at_ns), move |sim| {
            if let Some((edit_idx, commit_ns, deadline_ns)) = obs_read.active_quiet_edit_window() {
                record_fatal(
                    &fatal_reads,
                    RunError::new(format!(
                        "scheduled read on host-{reader_index} at {}ns started during active quiet edit[{edit_idx}] propagation window [{commit_ns}ns, {deadline_ns}ns]",
                        item.at_ns
                    )),
                );
                return;
            }

            if item.eligible {
                let mut acc = accumulator.lock().expect("accumulator lock poisoned");
                acc.eligible_read_attempts = acc.eligible_read_attempts.saturating_add(1);
                acc.pending_eligible_reads = acc.pending_eligible_reads.saturating_add(1);
            }

            let target = item.target;
            let eligible = item.eligible;

            if !has_lifecycle_events {
                // Preserve exact Stage 1 task-ownership and trace behavior
                // when no sleep/departure lifecycle events are configured.
                let active_guard = ActiveReadGuard::acquire(&active_reads_item);
                let _ = sim.spawn_scenario(async move {
                    let _active_guard = active_guard;
                    let clock = Arc::clone(reader_host.clock());
                    let start_ns = clock.now().as_nanos();
                    let attempt_wire = OutboundWireCounter::new();

                    let deadline_dur = if eligible {
                        t_read_max
                    } else {
                        let remaining = t_end_ns.saturating_sub(start_ns);
                        DurationNs::from_nanos(t_read_max.as_nanos().min(remaining))
                    };

                    let read_cancel = if eligible {
                        CancellationToken::new()
                    } else {
                        tail_cancel_child
                    };

                    let outcome = execute_read_target(
                        &reader_host,
                        reader_index,
                        target,
                        col_truth.as_ref(),
                        &obs_read,
                        env_resolvers.as_ref(),
                        &WireScope::read(&attempt_wire, item.seq, eligible),
                        read_cancel,
                        Some((&clock, deadline_dur)),
                    )
                    .await;

                    let end_ns = clock.now().as_nanos();
                    let ttfp_ns = end_ns.saturating_sub(start_ns);
                    let wire_bytes = attempt_wire.total_wire_bytes();

                    completed_queue
                        .lock()
                        .expect("completed read queue lock poisoned")
                        .push_back(CompletedReadEvent {
                            seq: item.seq,
                            eligible,
                            ttfp_ns,
                            wire_bytes,
                            outcome,
                        });
                });
                return;
            }

            // Lifecycle-aware path: sleeping/departed hosts cannot initiate
            // local or remote reads, and in-flight reads run on the reader's
            // own TaskGroup so sleep_host freezes them and depart_host cancels
            // them while a scenario-level watcher enforces wall-clock timeout.
            if sim.host_state(reader_id) != Ok(HostState::Running) {
                completed_queue
                    .lock()
                    .expect("completed read queue lock poisoned")
                    .push_back(CompletedReadEvent {
                        seq: item.seq,
                        eligible,
                        ttfp_ns: 0,
                        wire_bytes: 0,
                        outcome: ReadAttemptOutcome::Failed {
                            remote_fetches: 0,
                            corrupt_rejections: 0,
                            local_corrupt: false,
                        },
                    });
                return;
            }

            let sim_clock = sim.clock();
            let start_ns = sim_clock.now().as_nanos();
            let deadline_dur = if eligible {
                t_read_max
            } else {
                let remaining = t_end_ns.saturating_sub(start_ns);
                DurationNs::from_nanos(t_read_max.as_nanos().min(remaining))
            };
            let attempt_wire = OutboundWireCounter::new();
            let read_cancel = CancellationToken::new();
            let done_signal = CancellationToken::new();
            let recorded = Arc::new(AtomicBool::new(false));

            let host_wire = attempt_wire.clone();
            let host_cancel = read_cancel.clone();
            let done_guard = CancelOnDrop(done_signal.clone());
            let host_recorded = Arc::clone(&recorded);
            let host_queue = Arc::clone(&completed_queue);
            let host_sim_clock = sim_clock.clone();
            let host_obs = obs_read.clone();

            let spawn_res = reader_tasks.spawn(async move {
                let _done_guard = done_guard;
                if host_recorded.load(Ordering::SeqCst) {
                    return;
                }
                let outcome = execute_read_target(
                    &reader_host,
                    reader_index,
                    target,
                    col_truth.as_ref(),
                    &host_obs,
                    env_resolvers.as_ref(),
                    &WireScope::read(&host_wire, item.seq, eligible),
                    host_cancel,
                    None,
                )
                .await;

                if !host_recorded.swap(true, Ordering::SeqCst) {
                    let end_ns = host_sim_clock.now().as_nanos();
                    host_queue
                        .lock()
                        .expect("completed read queue lock poisoned")
                        .push_back(CompletedReadEvent {
                            seq: item.seq,
                            eligible,
                            ttfp_ns: end_ns.saturating_sub(start_ns),
                            wire_bytes: host_wire.total_wire_bytes(),
                            outcome,
                        });
                }
            });

            if spawn_res.is_err() {
                if !recorded.swap(true, Ordering::SeqCst) {
                    completed_queue
                        .lock()
                        .expect("completed read queue lock poisoned")
                        .push_back(CompletedReadEvent {
                            seq: item.seq,
                            eligible,
                            ttfp_ns: 0,
                            wire_bytes: 0,
                            outcome: ReadAttemptOutcome::Failed {
                                remote_fetches: 0,
                                corrupt_rejections: 0,
                                local_corrupt: false,
                            },
                        });
                }
                return;
            }

            let watcher_tail = if eligible {
                CancellationToken::new()
            } else {
                tail_cancel_child
            };
            let active_guard = ActiveReadGuard::acquire(&active_reads_item);
            let _ = sim.spawn_scenario(async move {
                let _active_guard = active_guard;
                let wait_done = pin!(done_signal.cancelled());
                let wait_dep = pin!(departed_tok.cancelled());
                let wait_tail = pin!(watcher_tail.cancelled());
                let wait_deadline = pin!(sim_clock.sleep(deadline_dur));
                let wait_tail_or_deadline = pin!(select_biased(wait_tail, wait_deadline));
                let wait_stop = pin!(select_biased(wait_dep, wait_tail_or_deadline));

                match select_biased(wait_done, wait_stop).await {
                    Either::First(()) => {}
                    Either::Second(Either::First(())) => {
                        read_cancel.cancel();
                    }
                    Either::Second(Either::Second(_)) => {
                        read_cancel.cancel();
                        if obs_read.is_host_running(reader_id) {
                            let sleep_tok = current_sleep_token(&sleep_toks, reader_id);
                            let wait_dep2 = pin!(departed_tok.cancelled());
                            let wait_sleep2 = pin!(sleep_tok.cancelled());
                            let wait_dep_or_sleep = pin!(select_biased(wait_dep2, wait_sleep2));
                            let _ = select_biased(pin!(done_signal.cancelled()), wait_dep_or_sleep)
                                .await;
                        }
                    }
                }

                // Always guarantee a single CompletedReadEvent even when the
                // host TaskGroup synchronously dropped the read future on
                // permanent departure (signaling `done_signal` without having
                // recorded an outcome).
                if !recorded.swap(true, Ordering::SeqCst) {
                    let end_ns = sim_clock.now().as_nanos();
                    completed_queue
                        .lock()
                        .expect("completed read queue lock poisoned")
                        .push_back(CompletedReadEvent {
                            seq: item.seq,
                            eligible,
                            ttfp_ns: end_ns.saturating_sub(start_ns),
                            wire_bytes: attempt_wire.total_wire_bytes(),
                            outcome: ReadAttemptOutcome::Failed {
                                remote_fetches: 0,
                                corrupt_rejections: 0,
                                local_corrupt: false,
                            },
                        });
                }
            });
        })?;
    }

    Ok((excluded_warmup_attempts, excluded_tail_attempts))
}
