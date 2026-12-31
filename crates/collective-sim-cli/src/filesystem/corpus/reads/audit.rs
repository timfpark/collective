//! Plan the exact path from authenticated directory entries and part lengths,
//! not from a dry run of `Reader`. Compare it with both sides of the host API:
//! the reader's lookups (including hits) and the simulator's decoded calls.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;

use collective_fs::draft::catalog::{FANOUT, Layout, PAGE_SIZE};
use collective_fs::draft::directory::{Directory, EntryKind};
use collective_fs::draft::reader::{ReadError as FsError, Reader};
use collective_host::{PeerClientError, ReadError};
use collective_object::{Cid, ObjectRef};
use collective_transport::TransportError;

use super::{
    Answer, Error, Fault, Graph, Objects, Op, Plan, RETRIES, Request, Run, Sample, Schedule,
    Session, Target, Trial,
};
use crate::filesystem::corpus::combined;
use crate::filesystem::corpus::graph::{FileLayout, Profile, reader_answer};
use crate::filesystem::corpus::manifests::Manifest;
use crate::filesystem::corpus::parallel::FaultPoint;
use crate::filesystem::corpus::{Case, Json, object, personal_web};
use crate::filesystem::{DRAFT, Lookup};

pub(super) struct Access {
    profile: Profile,
    pub(super) cids: Vec<Cid>,
    directory_count: usize,
    directory_ends: Vec<usize>,
    metadata_count: usize,
    inline_bytes: usize,
    leaf_lengths: Vec<u64>,
}

impl Request {
    pub(in crate::filesystem::corpus) fn planned_lookups(
        &self,
        graph: &Graph,
    ) -> Result<Vec<Cid>, Error> {
        Ok(Access::plan(graph, self, false)?.cids)
    }
}

impl combined::Directory {
    /// Select the pages covering these ranks from a full traversal in
    /// preorder. This depends on left packing, not the reader's fence search.
    fn proof(&self, ranks: Range<usize>, output: &mut Vec<Cid>) -> Result<(), Error> {
        if let [root] = self.pages.as_slice() {
            output.push(root.clone());
            return Ok(());
        }
        let mut capacity = PAGE_SIZE;
        while capacity < self.entries.len() {
            capacity *= FANOUT;
        }
        let mut pending = vec![(0, capacity)];
        for cid in &self.pages {
            let (start, size) = pending.pop().ok_or("extra ordered page")?;
            if start < ranks.end && start + size > ranks.start {
                output.push(cid.clone());
            }
            if size > PAGE_SIZE {
                let span = size / FANOUT;
                for i in (0..FANOUT).rev() {
                    let child = start + i * span;
                    if child < self.entries.len() {
                        pending.push((child, span));
                    }
                }
            }
        }
        if !pending.is_empty() {
            return Err("incomplete ordered directory".into());
        }
        Ok(())
    }
}

impl Access {
    pub(super) fn fault_cid(&self, target: &Target) -> Result<&Cid, Error> {
        let index = match target.request.fault_point(target.case) {
            FaultPoint::Last => self.cids.len().checked_sub(1),
            FaultPoint::LeftNeighbor => self.directory_count.checked_sub(2),
            FaultPoint::LastIndex => self
                .metadata_count
                .checked_sub(1)
                .filter(|&i| i > self.directory_count),
        };
        index
            .and_then(|i| self.cids.get(i))
            .ok_or_else(|| "missing archive fault target".into())
    }

    fn catalog_path(
        graph: &Graph,
        request: &Request,
        directory_ends: &mut Vec<usize>,
    ) -> Result<(Vec<Cid>, Option<FileLayout>), Error> {
        let mut child = graph.root.clone();
        let mut cids = Vec::new();
        let mut components = request.path.split_terminator('/').peekable();
        while let Some(name) = components.next() {
            let dir = combined::Directory::load(graph, &child)?;
            let rank = dir.entries.partition_point(|e| e.name.as_str() < name);
            let Some(entry) = dir.entries.get(rank).filter(|e| e.name == name) else {
                if components.peek().is_some() || request.expected != Answer::Absent {
                    return Err(format!("missing ordered entry {name}").into());
                }
                // In a gap both neighbors are required, even across leaves.
                dir.proof(rank.saturating_sub(1)..rank + 1, &mut cids)?;
                directory_ends.push(cids.len());
                return Ok((cids, None));
            };
            dir.proof(rank..rank + 1, &mut cids)?;
            directory_ends.push(cids.len());
            if matches!(graph.profile, Profile::Catalog(_))
                && matches!(request.op, Op::Lookup)
                && components.peek().is_none()
            {
                return Ok((cids, None));
            }
            child = entry.child.clone();
            if entry.kind == EntryKind::File {
                if components.peek().is_some() {
                    return Err("file used as an ordered ancestor".into());
                }
                cids.push(child.cid().clone());
                return Ok((cids, Some(graph.file_layout(&child)?)));
            }
        }
        let dir = combined::Directory::load(graph, &child)?;
        let Op::List(limit) = request.op else {
            return Err("expected a directory listing".into());
        };
        dir.proof(0..limit.unwrap_or(dir.entries.len()).max(1), &mut cids)?;
        directory_ends.push(cids.len());
        Ok((cids, None))
    }

    fn flat_path(
        graph: &Graph,
        request: &Request,
    ) -> Result<(Vec<Cid>, Option<FileLayout>), Error> {
        let mut child = graph.root.clone();
        let mut cids = vec![child.cid().clone()];
        let mut file = None;
        let mut components = request.path.split_terminator('/').peekable();
        while let Some(name) = components.next() {
            let dir = Directory::decode(&child, &graph.objects[child.cid()], DRAFT)?;
            let Some(entry) = dir.entries().iter().find(|e| e.name == name) else {
                if components.peek().is_none() && request.expected == Answer::Absent {
                    break;
                }
                return Err(format!("missing control entry {name}").into());
            };
            child = entry.child.clone();
            cids.push(child.cid().clone());
            if entry.kind == EntryKind::File {
                file = Some(graph.file_layout(&child)?);
            }
        }
        Ok((cids, file))
    }

    pub(super) fn plan(graph: &Graph, request: &Request, playback: bool) -> Result<Self, Error> {
        let mut directory_ends = Vec::new();
        let (mut cids, file) = if graph.profile.catalog_layout().is_some() {
            Self::catalog_path(graph, request, &mut directory_ends)?
        } else {
            Self::flat_path(graph, request)?
        };
        let directory_count = cids.len() - usize::from(file.is_some());
        if graph.profile.catalog_layout().is_none() {
            directory_ends.extend(1..=directory_count);
        }
        let mut metadata_count = cids.len();
        let mut inline_bytes = 0;
        let mut leaf_lengths = Vec::new();
        if let Some(file) = file {
            inline_bytes = file.inline_bytes;
            if !file.parts.is_empty() {
                let range = match &request.op {
                    Op::Range(r, _) => r.clone(),
                    Op::Read => 0..usize::try_from(file.length)?,
                    _ => 0..0,
                };
                if !range.is_empty() {
                    // Independently intersect the complete ordered inventories,
                    // not the reader's traversal of selected nodes.
                    let mut seen: BTreeSet<_> = cids.iter().cloned().collect();
                    for level in file.levels.iter().rev() {
                        let mut offset = 0;
                        for node in level {
                            let end = offset + usize::try_from(node.length)?;
                            if offset < range.end
                                && end > range.start
                                && seen.insert(node.child.cid().clone())
                            {
                                cids.push(node.child.cid().clone());
                            }
                            offset = end;
                        }
                    }
                    metadata_count = cids.len();
                    // Playback reopens a straddling Gear part from cache on
                    // the next window. Deduplication is per verified range.
                    let window = if playback {
                        personal_web::READ_WINDOW
                    } else {
                        range.len()
                    };
                    for start in (range.start..range.end).step_by(window) {
                        let stop = (start + window).min(range.end);
                        let mut offset = 0;
                        for part in &file.parts {
                            let end = offset + usize::try_from(part.length)?;
                            if offset < stop && end > start && seen.insert(part.child.cid().clone())
                            {
                                cids.push(part.child.cid().clone());
                                leaf_lengths.push(part.length);
                            }
                            offset = end;
                        }
                        if offset as u64 != file.length || range.end > offset {
                            return Err("wrong data part span".into());
                        }
                        seen.clear();
                    }
                }
            }
        }
        Ok(Self {
            profile: graph.profile,
            cids,
            directory_count,
            directory_ends,
            metadata_count,
            inline_bytes,
            leaf_lengths,
        })
    }
}

impl Session {
    pub(super) async fn measure(
        &self,
        target: &Target,
        objects: &Objects,
        cached: &[Cid],
        fault: Option<Fault>,
        trial: Option<&Trial>,
    ) -> Result<Sample, Error> {
        let access = target.access.as_ref().ok_or("unsupported control")?;
        let mut held: BTreeSet<_> = cached.iter().cloned().collect();
        let store = self.ctx.store();
        if store.live_object_cids() != held || store.durable_object_cids() != held {
            return Err("unexpected initial reader cache".into());
        }
        let retained = access.cids.iter().all(|cid| held.contains(cid));
        let transport = self.ctx.transport();
        let root = ObjectRef::public(access.cids[0].clone());
        let request = &target.request;
        let before = transport.telemetry();
        let start_ns = self.reader.clock().now().as_nanos();
        let mut first_window_ns = None;
        let result = if let Some(trial) = trial {
            trial
                .answer(
                    &self.reader,
                    access.profile,
                    root,
                    &request.path,
                    &request.op,
                    fault == Some(Fault::Interrupt),
                )
                .await
        } else if matches!(target.case, Case::PersonalWeb { .. }) && matches!(request.op, Op::Read)
        {
            let source = self.clone();
            combined::answer_with_pages(
                access.profile,
                root,
                &request.path,
                &request.op,
                async move |cid: &Cid| source.fetch(cid).await,
                Some(&mut || {
                    first_window_ns = Some(self.reader.clock().now().as_nanos() - start_ns)
                }),
            )
            .await
        } else if access.profile.catalog_layout().is_some() {
            let source = self.clone();
            combined::answer(
                access.profile,
                root,
                &request.path,
                &request.op,
                async move |cid| source.fetch(cid).await,
            )
            .await
        } else {
            let source = self.clone();
            let mut reader = Reader::new(root, DRAFT, async move |cid| source.fetch(cid).await)?
                .with_file_schema(access.profile.file_schema());
            reader_answer(&mut reader, access.profile, &request.path, &request.op).await
        };
        let elapsed_ns = self.reader.clock().now().as_nanos() - start_ns;
        let after = transport.telemetry();
        let (lookups, requests, pages) = if let Some(trial) = trial {
            let calls = self.log.take_calls(&self.ctx, self.transport)?;
            let (lookups, metrics) = trial.finish(&calls)?;
            let requests = metrics
                .calls
                .iter()
                .flat_map(|c| c.cids.iter().cloned())
                .collect();
            (lookups, requests, Some(metrics))
        } else {
            let requests = self.log.take_requests(&self.ctx, self.transport)?;
            (self.log.take_lookups(), requests, None)
        };
        if retained && (before != after || !requests.is_empty() || result.is_err()) {
            return Err("fully retained operation failed or used the network".into());
        }
        if let Some(fault @ (Fault::Missing | Fault::Corrupt)) = fault {
            let Some(FsError::Fetch {
                cid,
                source: ReadError::FetchFailed { last_error, .. },
            }) = result
                .as_ref()
                .err()
                .and_then(|e| e.downcast_ref::<FsError<ReadError>>())
            else {
                return Err(format!("expected {fault:?} archive fetch failure").into());
            };
            if cid != access.fault_cid(target)?
                || !matches!(
                    (fault, last_error),
                    (
                        Fault::Missing,
                        PeerClientError::Transport(TransportError::NotFound)
                    ) | (Fault::Corrupt, PeerClientError::IntegrityMismatch { .. })
                )
            {
                return Err(format!("wrong archive failure at {cid}: {last_error}").into());
            }
        }
        if fault == Some(Fault::Interrupt)
            && (!matches!(
                result
                    .as_ref()
                    .err()
                    .and_then(|e| e.downcast_ref::<FsError<ReadError>>()),
                Some(FsError::Fetch {
                    source: ReadError::Cancelled { .. },
                    ..
                })
            ) || !requests.contains(access.fault_cid(target)?)
                || pages.as_ref().is_none_or(|m| m.cancelled.is_empty()))
        {
            return Err("interrupted proof was not cancelled in flight".into());
        }

        let mut useful_bytes = 0;
        let failure = match result {
            Ok(answer) if answer == request.expected => {
                if let Answer::Bytes(bytes) = answer {
                    useful_bytes = bytes.len() as u64;
                }
                None
            }
            Ok(_) => return Err("reader disagrees with logical archive".into()),
            Err(error) => match error.downcast_ref::<FsError<ReadError>>() {
                Some(FsError::Fetch {
                    cid,
                    source: ReadError::UnavailableLocally { .. } | ReadError::FetchFailed { .. },
                }) if lookups.iter().any(|f| &f.cid == cid && f.raw.is_none()) => {
                    Some(error.to_string())
                }
                Some(FsError::Fetch {
                    source: ReadError::Cancelled { .. },
                    ..
                }) if fault == Some(Fault::Interrupt) => Some(error.to_string()),
                _ => return Err(error),
            },
        };
        let mut sample = Sample {
            case: target.case,
            #[cfg(feature = "compression-trial")]
            compression: matches!(access.profile, Profile::Compression(_)),
            start_ns,
            elapsed_ns,
            first_window_ns,
            failure,
            lookups: lookups.iter().map(|f| f.cid.clone()).collect(),
            requests,
            local_hits: 0,
            retries: 0,
            round_trips: after.requests_succeeded - before.requests_succeeded,
            corrupt_rejections: 0,
            metadata_objects: 0,
            metadata_bytes: 0,
            metadata_requests: 0,
            directory_requests: 0,
            directory_calls: Vec::new(),
            metadata_request_bytes: 0,
            metadata_reply_bytes: 0,
            inline_payload_bytes: 0,
            leaf_payload_bytes: 0,
            remote_body_bytes: 0,
            request_bytes: after.tx_bytes - before.tx_bytes,
            reply_bytes: after.rx_bytes - before.rx_bytes,
            useful_bytes,
            cache_bytes: store.usage_snapshot().live_object_bytes,
            pages,
        };
        sample.audit(access, objects, &mut held, &lookups)?;
        #[cfg(feature = "compression-trial")]
        if matches!(access.profile, Profile::Compression(_))
            && sample.failure.is_some() != matches!(fault, Some(Fault::Missing | Fault::Corrupt))
        {
            return Err("unexpected compression trial read failure".into());
        }
        if fault == Some(Fault::Corrupt) && sample.corrupt_rejections != 1 {
            return Err("corrupt archive reply was not rejected exactly once".into());
        }
        let mut expected_retries = sample.pages.as_ref().map_or(0, |p| p.deferred_items());
        if fault == Some(Fault::DropOnce) {
            let dropped = access.fault_cid(target)?;
            // Losing a request loses every item on it, not just the CID
            // selected by the fault schedule.
            expected_retries += match &sample.pages {
                Some(m) => m
                    .calls
                    .iter()
                    .find(|c| c.cids.contains(dropped) && c.outcome.is_err())
                    .ok_or("missing dropped request")?
                    .cids
                    .len() as u64,
                None => 1,
            };
            if sample.failure.is_some()
                || sample.retries != expected_retries
                || !lookups.iter().any(|l| &l.cid == dropped && l.attempts == 2)
            {
                return Err("dropped archive request did not complete on its single retry".into());
            }
        }
        if let Some(pages) = &sample.pages {
            let rejected = matches!(fault, Some(Fault::Missing | Fault::Corrupt));
            let failed = lookups.iter().filter(|l| l.raw.is_none()).count();
            if sample.failure.is_some() != (rejected || fault == Some(Fault::Interrupt))
                || failed != pages.cancelled.len() + usize::from(rejected)
                || sample.retries != expected_retries
            {
                return Err("unexpected scheduled read outcome".into());
            }
        }
        if store.live_object_cids() != held || store.durable_object_cids() != held {
            return Err("reader retained more or less than the verified path".into());
        }
        if after.requests_sent - before.requests_sent != sample.network_calls()
            || after.requests_failed - before.requests_failed + sample.round_trips
                != sample.network_calls()
        {
            return Err("request trace disagrees with transport counters".into());
        }
        Ok(sample)
    }
}

/// Keep actual flat one-shot calls by network, seed and target. For catalogs
/// also pair each directory on the path, not a mean or a tree-height estimate.
#[derive(Default)]
pub(super) struct ColdChecks {
    flat: BTreeMap<(&'static str, u64), BTreeMap<usize, Vec<u64>>>,
}

impl ColdChecks {
    pub(super) fn record(
        &mut self,
        network: &'static str,
        seed: u64,
        plan: &Plan,
        run: &Run,
    ) -> Result<Json, Error> {
        let case = plan.targets.first().ok_or("empty paired archive")?.case;
        let limit = match case {
            Case::Catalogs => 1,
            Case::Manifests => 2,
            _ => return Err("unexpected cold metadata trial".into()),
        };
        let flat = self.flat.entry((network, seed)).or_default();
        let mut matched = 0;
        let mut capacity = 0;
        let mut directories = 0;
        let mut worst = BTreeMap::new();
        let mut maximum = 0;
        let mut excess = 0;
        if plan.targets.len() != run.visits.len() {
            return Err("incomplete paired archive run".into());
        }
        for (i, (target, visit)) in plan.targets.iter().zip(&run.visits).enumerate() {
            let Some(access) = &target.access else {
                continue;
            };
            let cold = visit.one_shot.as_ref().ok_or("missing cold archive read")?;
            let rejected = matches!(target.request.fault, Some(Fault::Missing | Fault::Corrupt));
            if cold.failure.is_some() != rejected
                || [&visit.cold_list, &visit.after_listing, &visit.repeat]
                    .iter()
                    .any(|s| s.as_ref().is_none_or(|s| s.failure.is_some()))
                || visit
                    .repeat
                    .as_ref()
                    .is_some_and(|s| !s.requests.is_empty())
            {
                return Err(format!(
                    "{network} seed {seed} target {i}: unexpected archive outcome"
                )
                .into());
            }
            let (control, adaptive, requests) = match (case, access.profile) {
                (Case::Manifests, Profile::Combined(Layout::Ordered, policy)) => {
                    if matches!(target.request.op, Op::List(_)) {
                        continue;
                    }
                    (
                        policy == Manifest::Flat,
                        policy == Manifest::Adaptive,
                        vec![cold.metadata_requests - cold.directory_requests],
                    )
                }
                (Case::Catalogs, Profile::Catalog(layout)) => {
                    let list = &run.visits[target.parent_listing].one_shot;
                    if visit.cold_list.as_ref().map(|s| &s.directory_calls)
                        != list.as_ref().map(|s| &s.directory_calls)
                    {
                        return Err("priming and standalone directory calls disagree".into());
                    }
                    if rejected {
                        continue; // Neither unavailable nor corrupt is a proven miss.
                    }
                    if matches!(target.request.expected, Answer::Listing(257, _))
                        && matches!(target.request.op, Op::List(None))
                    {
                        capacity += 1;
                    }
                    if cold.directory_calls.is_empty()
                        || cold.directory_calls.iter().sum::<u64>() != cold.directory_requests
                    {
                        return Err("missing cold directory request accounting".into());
                    }
                    (
                        layout == Layout::Flat,
                        layout == Layout::Adaptive,
                        cold.directory_calls.clone(),
                    )
                }
                _ => return Err("unexpected archive policy for cold comparison".into()),
            };
            if control {
                flat.insert(i, requests.clone());
            }
            let Some(baseline) = flat.get(&i) else {
                continue; // Capacity only, not a zero-cost flat read.
            };
            if requests.len() != baseline.len() {
                return Err("unmatched directory path".into());
            }
            matched += 1;
            for (depth, (&calls, &base)) in requests.iter().zip(baseline).enumerate() {
                let extra = calls.saturating_sub(base);
                maximum = maximum.max(extra);
                if case == Case::Catalogs {
                    directories += 1;
                    let kind = if depth + 1 == requests.len() {
                        target.request.kind()
                    } else {
                        "path_hit"
                    };
                    if worst.get(kind).is_none_or(|&(prior, _)| extra > prior) {
                        worst.insert(
                            kind,
                            (
                                extra,
                                object([
                                    ("target_index", Json::uint(i as u64)),
                                    ("depth", Json::uint(depth as u64)),
                                    ("flat_requests", Json::uint(base)),
                                    ("requests", Json::uint(calls)),
                                    ("extra_requests", Json::uint(extra)),
                                ]),
                            ),
                        );
                    }
                }
                if extra > limit {
                    excess += 1;
                    if adaptive {
                        return Err(format!(
                            "{network} seed {seed} target {i} depth {depth}: {calls} serial metadata calls vs {base} flat"
                        ).into());
                    }
                }
            }
        }
        if matched == 0 || matched != flat.len() {
            return Err("incomplete matched cold metadata reads".into());
        }
        let mut result = object([
            ("seed", Json::uint(seed)),
            ("matched_reads", Json::uint(matched as u64)),
            ("allowed_extra_requests", Json::uint(limit)),
            ("max_extra_requests", Json::uint(maximum)),
            ("over_limit", Json::uint(excess)),
        ]);
        if case == Case::Catalogs
            && let Json::Object(fields) = &mut result
        {
            fields.extend([
                ("matched_directories".into(), Json::uint(directories)),
                ("verified_257_listings".into(), Json::uint(capacity)),
                (
                    "worst_by_operation".into(),
                    Json::Object(worst.into_iter().map(|(k, (_, v))| (k.into(), v)).collect()),
                ),
            ]);
        }
        Ok(result)
    }
}

impl Sample {
    fn audit(
        &mut self,
        access: &Access,
        objects: &Objects,
        held: &mut BTreeSet<Cid>,
        lookups: &[Lookup],
    ) -> Result<(), Error> {
        // The reader must consume the serial proof, even if independent
        // siblings were issued or completed in another order.
        let path = self.pages.as_ref().map_or(&self.lookups, |m| &m.consumed);
        if !access.cids.starts_with(path) || (self.failure.is_none() && *path != access.cids) {
            return Err("unexpected lookup path".into());
        }
        let serial = self
            .pages
            .as_ref()
            .is_none_or(|m| m.schedule == Schedule::Serial);
        let mut positions = BTreeMap::new();
        if let Some(pages) = &self.pages {
            positions.extend(access.cids.iter().enumerate().map(|(i, cid)| (cid, i)));
            if (serial && self.lookups != pages.consumed)
                || (self.failure.is_none() && self.lookups.len() != access.cids.len())
                || pages.calls.iter().filter(|c| c.outcome.is_ok()).count() as u64
                    != self.round_trips
                || pages.calls.iter().map(|c| c.request_bytes).sum::<u64>() != self.request_bytes
                || pages.calls.iter().map(|c| c.reply_bytes).sum::<u64>() != self.reply_bytes
                || (self.failure.is_none() && lookups.iter().any(|l| l.raw.is_none()))
            {
                return Err(
                    "page log disagrees with verified traversal or transport totals".into(),
                );
            }
            // Charge the frame once, not once per item. Neither data objects
            // nor requests crossing a directory/file boundary may be batched.
            for call in &pages.calls {
                let first = *positions
                    .get(&call.cids[0])
                    .ok_or("unrelated page request")?;
                if call.cids.len() > 1
                    && call.cids.iter().any(|cid| {
                        positions.get(cid).is_none_or(|&i| {
                            i >= access.metadata_count
                                || (i < access.directory_count) != (first < access.directory_count)
                        })
                    })
                {
                    return Err("batch outside one metadata frontier".into());
                }
                self.directory_requests += u64::from(first < access.directory_count);
                if first < access.metadata_count {
                    self.metadata_requests += 1;
                    self.metadata_request_bytes += call.request_bytes;
                    self.metadata_reply_bytes += call.reply_bytes;
                }
            }
        }
        let mut calls = self.requests.iter();
        for (ordinal, lookup) in lookups.iter().enumerate() {
            let cid = &lookup.cid;
            let i = if self.pages.is_some() {
                positions
                    .remove(cid)
                    .ok_or("duplicate or unrelated page lookup")?
            } else {
                ordinal
            };
            let local = held.contains(cid);
            let success = if serial {
                self.failure.is_none() || i + 1 < lookups.len()
            } else {
                lookup.raw.is_some()
            };
            let telemetry = lookup.telemetry;
            if lookup.attempts == 0
                && !success
                && self
                    .pages
                    .as_ref()
                    .is_some_and(|p| p.cancelled.contains(cid))
            {
                // A sibling failed before this admitted lookup reached the wire.
                continue;
            }
            if lookup.raw.is_some() != success
                || telemetry.local_hits != u64::from(local)
                || telemetry.remote_fetches != u64::from(!local && success)
                || (self.pages.is_some() && telemetry.bytes_fetched > lookup.reply_bytes)
                || (local && (!success || lookup.attempts != 0))
            {
                return Err(format!("incorrect verification or cache hit for {cid}").into());
            }
            if !local {
                if !(1..=1 + u64::from(RETRIES)).contains(&lookup.attempts)
                    || lookup.attempts - 1 > lookup.failed_calls
                    || (serial && !(0..lookup.attempts).all(|_| calls.next() == Some(cid)))
                {
                    return Err(format!("unexpected GetObject calls for {cid}").into());
                }
                self.retries += lookup.attempts - 1;
            }
            self.local_hits += telemetry.local_hits;
            self.corrupt_rejections += telemetry.corrupt_rejections;
            if self.pages.is_none() && i < access.directory_count {
                self.directory_requests += lookup.attempts;
            }
            if self.pages.is_none() && i < access.metadata_count {
                self.metadata_requests += lookup.attempts;
                self.metadata_request_bytes += lookup.request_bytes;
                self.metadata_reply_bytes += lookup.reply_bytes;
            }
            if let Some(bytes) = &lookup.raw {
                if objects.get(cid) != Some(bytes) {
                    return Err(format!("host returned wrong bytes for {cid}").into());
                }
                held.insert(cid.clone());
                let payload = if i < access.metadata_count {
                    let inline = if i + 1 == access.metadata_count {
                        access.inline_bytes as u64
                    } else {
                        0
                    };
                    self.metadata_objects += 1;
                    let stored = access.profile.stored_body(cid, bytes, inline)?;
                    self.metadata_bytes += bytes.len() as u64 - stored;
                    self.inline_payload_bytes += inline;
                    stored
                } else {
                    let length = access.leaf_lengths[i - access.metadata_count];
                    self.leaf_payload_bytes += length;
                    access.profile.stored_body(cid, bytes, length)?
                };
                if !local {
                    self.remote_body_bytes += payload;
                }
            }
        }
        if serial && calls.next().is_some() {
            return Err("unrelated GetObject request".into());
        }
        if self.case == Case::Catalogs
            || (self.case == Case::Combined && serial && self.pages.is_some())
        {
            let mut start = 0;
            for &end in &access.directory_ends {
                let proof = lookups
                    .get(start..end)
                    .ok_or("incomplete directory proof")?;
                self.directory_calls
                    .push(proof.iter().map(|l| l.attempts).sum());
                start = end;
            }
            if self.directory_calls.iter().sum::<u64>() != self.directory_requests
                || (self.case == Case::Catalogs && start != lookups.len())
            {
                return Err("non-directory access in catalog trial".into());
            }
        }
        Ok(())
    }
}
