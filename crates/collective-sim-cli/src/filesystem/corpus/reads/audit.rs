//! Plan the exact path from authenticated directory entries and part lengths,
//! not from a dry run of `Reader`. Compare it with both sides of the host API:
//! the reader's lookups (including hits) and the simulator's decoded calls.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;

use collective_fs::draft::catalog::{FANOUT, PAGE_SIZE};
use collective_fs::draft::directory::{Directory, EntryKind};
use collective_fs::draft::reader::{ReadError as FsError, Reader};
use collective_host::{PeerClientError, ReadError};
use collective_object::{Cid, ObjectRef};
use collective_transport::TransportError;

use super::{
    Answer, Error, Fault, Graph, Objects, Op, Plan, RETRIES, Request, Run, Sample, Session, Target,
};
use crate::filesystem::corpus::combined;
use crate::filesystem::corpus::graph::{FileLayout, Profile, reader_answer};
use crate::filesystem::corpus::manifests::Manifest;
use crate::filesystem::corpus::{Json, object};
use crate::filesystem::{DRAFT, Lookup};

pub(super) struct Access {
    profile: Profile,
    pub(super) cids: Vec<Cid>,
    directory_count: usize,
    metadata_count: usize,
    inline_bytes: usize,
    leaf_lengths: Vec<u64>,
}

impl Request {
    pub(in crate::filesystem::corpus) fn planned_lookups(
        &self,
        graph: &Graph,
    ) -> Result<Vec<Cid>, Error> {
        Ok(Access::plan(graph, self)?.cids)
    }
}

impl combined::Directory {
    /// Select the pages covering these ranks from a full traversal in
    /// preorder. This depends on left packing, not the reader's fence search.
    fn proof(&self, ranks: Range<usize>, output: &mut Vec<Cid>) -> Result<(), Error> {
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
    fn ordered_path(
        graph: &Graph,
        request: &Request,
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
                return Ok((cids, None));
            };
            dir.proof(rank..rank + 1, &mut cids)?;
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

    pub(super) fn plan(graph: &Graph, request: &Request) -> Result<Self, Error> {
        let (mut cids, file) = if matches!(graph.profile, Profile::Ordered(_)) {
            Self::ordered_path(graph, request)?
        } else {
            Self::flat_path(graph, request)?
        };
        let directory_count = cids.len() - usize::from(file.is_some());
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
                    let mut offset = 0;
                    for part in &file.parts {
                        let end = offset + usize::try_from(part.length)?;
                        if offset < range.end
                            && end > range.start
                            && seen.insert(part.child.cid().clone())
                        {
                            cids.push(part.child.cid().clone());
                            leaf_lengths.push(part.length);
                        }
                        offset = end;
                    }
                    if offset as u64 != file.length || range.end > offset {
                        return Err("wrong data part span".into());
                    }
                }
            }
        }
        Ok(Self {
            profile: graph.profile,
            cids,
            directory_count,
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
        let source = self.clone();
        let request = &target.request;
        let before = transport.telemetry();
        let start_ns = self.reader.clock().now().as_nanos();
        let result = if let Profile::Ordered(policy) = access.profile {
            combined::answer(policy, root, &request.path, &request.op, async move |cid| {
                source.fetch(cid).await
            })
            .await
        } else {
            let mut reader = Reader::new(root, DRAFT, async move |cid| source.fetch(cid).await)?
                .with_file_schema(access.profile.file_schema());
            reader_answer(&mut reader, access.profile, &request.path, &request.op).await
        };
        let elapsed_ns = self.reader.clock().now().as_nanos() - start_ns;
        let after = transport.telemetry();
        let lookups = self.log.take_lookups();
        let requests = self.log.take_requests(&self.ctx, self.transport)?;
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
            if Some(cid) != access.cids.last()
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
                }) if lookups.last().is_some_and(|f| &f.cid == cid) => Some(error.to_string()),
                _ => return Err(error),
            },
        };
        let mut sample = Sample {
            case: target.case,
            start_ns,
            elapsed_ns,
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
            metadata_request_bytes: 0,
            metadata_reply_bytes: 0,
            inline_payload_bytes: 0,
            leaf_payload_bytes: 0,
            remote_body_bytes: 0,
            request_bytes: after.tx_bytes - before.tx_bytes,
            reply_bytes: after.rx_bytes - before.rx_bytes,
            useful_bytes,
            cache_bytes: store.usage_snapshot().live_object_bytes,
        };
        sample.audit(access, objects, &mut held, &lookups)?;
        if fault == Some(Fault::Corrupt) && sample.corrupt_rejections != 1 {
            return Err("corrupt archive reply was not rejected exactly once".into());
        }
        if fault == Some(Fault::DropOnce)
            && (sample.failure.is_some()
                || sample.retries != 1
                || lookups.last().is_none_or(|last| last.attempts != 2))
        {
            return Err("dropped archive request did not complete on its single retry".into());
        }
        if store.live_object_cids() != held || store.durable_object_cids() != held {
            return Err("reader retained more or less than the verified path".into());
        }
        if after.requests_sent - before.requests_sent != sample.requests.len() as u64
            || after.requests_failed - before.requests_failed + sample.round_trips
                != sample.requests.len() as u64
        {
            return Err("GetObject trace disagrees with transport counters".into());
        }
        Ok(sample)
    }
}

/// Keep the actual flat one-shot calls by network, seed and target. Neither
/// height nor an average over requests can establish the per-read limit.
#[derive(Default)]
pub(super) struct ManifestChecks {
    flat: BTreeMap<(&'static str, u64), BTreeMap<usize, u64>>,
}

impl ManifestChecks {
    pub(super) fn record(
        &mut self,
        network: &'static str,
        seed: u64,
        plan: &Plan,
        run: &Run,
    ) -> Result<Json, Error> {
        const LIMIT: u64 = 2;
        let flat = self.flat.entry((network, seed)).or_default();
        let mut matched = 0;
        let mut maximum = 0;
        let mut excess = 0;
        for (i, (target, visit)) in plan.targets.iter().zip(&run.visits).enumerate() {
            let Some(access) = &target.access else {
                continue;
            };
            let Profile::Ordered(policy) = access.profile else {
                return Err("unexpected manifest directory layout".into());
            };
            let cold = visit
                .one_shot
                .as_ref()
                .ok_or("missing cold manifest read")?;
            let rejected = matches!(target.request.fault, Some(Fault::Missing | Fault::Corrupt));
            if cold.failure.is_some() != rejected
                || [&visit.cold_list, &visit.after_listing, &visit.repeat]
                    .iter()
                    .any(|s| s.as_ref().is_none_or(|s| s.failure.is_some()))
            {
                return Err(format!(
                    "{network} seed {seed} target {i}: unexpected manifest outcome"
                )
                .into());
            }
            if matches!(target.request.op, Op::List(_)) {
                continue;
            }
            let requests = cold.metadata_requests - cold.directory_requests;
            if policy == Manifest::Flat {
                flat.insert(i, requests);
            }
            let Some(&baseline) = flat.get(&i) else {
                continue; // Capacity only, not a zero-cost flat read.
            };
            matched += 1;
            let extra = requests.saturating_sub(baseline);
            maximum = maximum.max(extra);
            if extra > LIMIT {
                excess += 1;
                if policy == Manifest::Adaptive {
                    return Err(format!(
                        "{network} seed {seed} target {i}: {requests} serial file metadata calls vs {baseline} flat"
                    ).into());
                }
            }
        }
        if matched == 0 || matched != flat.len() {
            return Err("incomplete matched cold manifest reads".into());
        }
        Ok(object([
            ("seed", Json::uint(seed)),
            ("matched_reads", Json::uint(matched as u64)),
            ("allowed_extra_requests", Json::uint(LIMIT)),
            ("max_extra_requests", Json::uint(maximum)),
            ("over_limit", Json::uint(excess)),
        ]))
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
        // A failed fetch must be the last lookup of an otherwise verified
        // prefix. No prefix, even a correct one, earns useful byte credit.
        if !access.cids.starts_with(&self.lookups)
            || (self.failure.is_none() && self.lookups != access.cids)
        {
            return Err("unexpected lookup path".into());
        }
        let mut calls = self.requests.iter();
        for (i, lookup) in lookups.iter().enumerate() {
            let cid = &lookup.cid;
            let local = held.contains(cid);
            let success = self.failure.is_none() || i + 1 < lookups.len();
            let telemetry = lookup.telemetry;
            if lookup.raw.is_some() != success
                || telemetry.local_hits != u64::from(local)
                || telemetry.remote_fetches != u64::from(!local && success)
                || (local && (!success || lookup.attempts != 0))
            {
                return Err(format!("incorrect verification or cache hit for {cid}").into());
            }
            if !local {
                if !(1..=1 + u64::from(RETRIES)).contains(&lookup.attempts)
                    || lookup.attempts - 1 > lookup.failed_calls
                    || !(0..lookup.attempts).all(|_| calls.next() == Some(cid))
                {
                    return Err(format!("unexpected GetObject calls for {cid}").into());
                }
                self.retries += lookup.attempts - 1;
            }
            self.local_hits += telemetry.local_hits;
            self.corrupt_rejections += telemetry.corrupt_rejections;
            if i < access.directory_count {
                self.directory_requests += lookup.attempts;
            }
            if i < access.metadata_count {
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
                    self.metadata_bytes += bytes.len() as u64 - inline;
                    self.inline_payload_bytes += inline;
                    inline
                } else {
                    let length = access.leaf_lengths[i - access.metadata_count];
                    self.leaf_payload_bytes += length;
                    length
                };
                if !local {
                    self.remote_body_bytes += payload;
                }
            }
        }
        if calls.next().is_some() {
            return Err("unrelated GetObject request".into());
        }
        Ok(())
    }
}
