//! Plan the exact path from authenticated directory entries and fixed offsets,
//! not from a dry run of `Reader`. Compare it with both sides of the host API:
//! the reader's lookups (including hits) and the simulator's decoded calls.

use std::collections::BTreeSet;

use collective_fs::draft::directory::{Directory, EntryKind};
use collective_fs::draft::file::{File, MAX_DATA_BYTES};
use collective_fs::draft::reader::{ReadError as FsError, Reader};
use collective_host::ReadError;
use collective_object::{Cid, ObjectRef};

use super::{Answer, Error, Graph, Objects, Op, RETRIES, Request, Sample, Session, Target};
use crate::filesystem::corpus::flat;
use crate::filesystem::{DRAFT, Lookup};

pub(super) struct Access {
    cids: Vec<Cid>,
    metadata_count: usize,
    inline_bytes: usize,
}

impl Access {
    pub(super) fn plan(graph: &Graph, request: &Request) -> Result<Self, Error> {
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
                file = Some(File::decode(&child, &graph.objects[child.cid()], DRAFT)?);
            }
        }
        let metadata_count = cids.len();
        let mut inline_bytes = 0;
        if let Some(file) = file {
            if let Some(bytes) = file.inline_bytes() {
                inline_bytes = bytes.len();
            } else {
                let range = match &request.op {
                    Op::Range(r, _) => r.clone(),
                    Op::Read => 0..usize::try_from(file.byte_len())?,
                    _ => 0..0,
                };
                if !range.is_empty() {
                    let first = range.start / MAX_DATA_BYTES;
                    let end = range.end.div_ceil(MAX_DATA_BYTES);
                    let parts = file.parts().get(first..end).ok_or("wrong flat part span")?;
                    for part in parts {
                        if !cids.contains(part.child.cid()) {
                            cids.push(part.child.cid().clone());
                        }
                    }
                }
            }
        }
        Ok(Self {
            cids,
            metadata_count,
            inline_bytes,
        })
    }
}

impl Session {
    pub(super) async fn measure(
        &self,
        target: &Target,
        objects: &Objects,
        cached: &[Cid],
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
        let mut reader = Reader::new(root, DRAFT, async move |cid| source.fetch(cid).await)?;
        let request = &target.request;
        let before = transport.telemetry();
        let start_ns = self.reader.clock().now().as_nanos();
        let result = flat::answer(&mut reader, &request.path, &request.op).await;
        let elapsed_ns = self.reader.clock().now().as_nanos() - start_ns;
        let after = transport.telemetry();
        let lookups = self.log.take_lookups();
        let requests = self.log.take_requests(&self.ctx, self.transport)?;
        if retained && (before != after || !requests.is_empty() || result.is_err()) {
            return Err("fully retained operation failed or used the network".into());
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
            metadata_reply_bytes: 0,
            request_bytes: after.tx_bytes - before.tx_bytes,
            reply_bytes: after.rx_bytes - before.rx_bytes,
            useful_bytes,
        };
        sample.audit(access, objects, &mut held, &lookups)?;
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
            if i < access.metadata_count {
                self.metadata_reply_bytes += lookup.reply_bytes;
            }
            if let Some(bytes) = &lookup.raw {
                if objects.get(cid) != Some(bytes) {
                    return Err(format!("host returned wrong bytes for {cid}").into());
                }
                held.insert(cid.clone());
                if i < access.metadata_count {
                    self.metadata_objects += 1;
                    self.metadata_bytes += bytes.len() as u64;
                    if i + 1 == access.metadata_count {
                        self.metadata_bytes -= access.inline_bytes as u64;
                    }
                }
            }
        }
        if calls.next().is_some() {
            return Err("unrelated GetObject request".into());
        }
        Ok(())
    }
}
