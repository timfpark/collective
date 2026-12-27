//! Independent cold sessions; repeat each verified operation against its
//! actual cache. In particular the million-name listing need not fit.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::sync::Arc;

use collective_fs::draft::catalog::{Layout, Reader};
use collective_fs::draft::directory::EntryKind;
use collective_host::{CachePolicy, GetObjectRequest};
use collective_sim::{HostConfig, SimConfig, Simulator, TraceFingerprint, TraceMode};
use collective_storage::LocalStore;
use collective_transport::TransportKind;
use sha2::{Digest, Sha256};

use super::{
    Answer, DRAFT, Error, Goal, Json, PUBLISHER_BUDGET, Probe, Publication, READER_BUDGET, Work,
    hash_name, object, work_json,
};
use crate::filesystem::{PROFILES, ReadLog, Session, broadband, host};
use crate::scorecard::{nanos_to_ms, nearest_rank_u64};

const CACHE: CachePolicy = CachePolicy::Opportunistic;

#[derive(PartialEq, Eq)]
struct Sample {
    latency_ns: u64,
    round_trips: u64,
    tx: u64,
    rx: u64,
    local_hits: u64,
    cache_bytes: u64,
    path_hash: String,
    work: Work,
}

impl Sample {
    fn json(&self, layout: Layout, probe: &Probe, phase: &str) -> Json {
        let (edit, objects, bytes) = probe.rewrites();
        object([
            ("operation", Json::string(probe.operation())),
            ("edit_index", Json::opt_uint(edit)),
            ("rewritten_objects", Json::uint(objects)),
            ("rewritten_bytes", Json::uint(bytes)),
            ("phase", Json::string(phase)),
            ("verified", Json::Bool(true)),
            ("latency_ns", Json::uint(self.latency_ns)),
            ("round_trips", Json::uint(self.round_trips)),
            ("request_bytes", Json::uint(self.tx)),
            ("reply_bytes", Json::uint(self.rx)),
            ("wire_bytes", Json::uint(self.tx + self.rx)),
            ("local_hits", Json::uint(self.local_hits)),
            ("cache_bytes", Json::uint(self.cache_bytes)),
            ("lookup_cids_sha256", Json::string(&self.path_hash)),
            ("work", work_json(layout, self.work)),
        ])
    }
}

async fn query(session: &Session, data: &Publication, probe: &Probe) -> Result<Sample, Error> {
    let mut held = session.ctx.store().live_object_cids();
    let mut cache_bytes = session.ctx.store().usage_snapshot().live_object_bytes;
    let transport = session.ctx.transport();
    let source = session.clone();
    let root = match &probe.goal {
        Goal::Edit(update) => &update.before,
        _ => &data.root,
    };
    let mut reader = Reader::new(data.layout, root.clone(), DRAFT, async move |cid| {
        source.fetch(cid).await
    })?;
    let before = transport.telemetry();
    let start = session.reader.clock().now().as_nanos();
    let verified = match &probe.goal {
        Goal::Lookup(expected) => reader.lookup(&probe.path).await? == *expected,
        Goal::List { first, expected } => {
            let mut cursor = reader.list(&probe.path).await?;
            let mut count = 0;
            let mut hash = Sha256::new();
            while let Some(window) = cursor.next().await? {
                for entry in window {
                    hash_name(&mut hash, &entry.name, entry.kind == EntryKind::Directory);
                    count += 1;
                }
                if *first {
                    break;
                }
            }
            Answer::Listing(count, format!("{:x}", hash.finalize())) == *expected
        }
        Goal::Edit(update) => {
            let batch = reader.edit(&probe.path, update.edit.clone()).await?;
            batch.len() == update.encoded.len()
                && batch.iter().zip(&update.encoded).all(|(page, cid)| {
                    page.cid() == cid
                        && data.pages.get(cid).map(AsRef::as_ref) == Some(page.raw_bytes())
                })
        }
    };
    let latency_ns = session.reader.clock().now().as_nanos() - start;
    let after = transport.telemetry();
    if !verified {
        return Err(format!("incorrect {} at '{}'", probe.operation(), probe.path).into());
    }

    // Reconcile the application's lookups with the independently decoded
    // GetObject calls, the accepted cache contents and actual wire totals.
    let lookups = session.log.take_lookups();
    let calls = session.log.take_requests(&session.ctx, session.transport)?;
    let mut remote = calls.iter();
    let mut seen = BTreeSet::new();
    let mut path = Sha256::new();
    let mut metadata = 0;
    let mut tx = 0;
    let mut rx = 0;
    let mut local_hits = 0;
    for lookup in &lookups {
        let cid = &lookup.cid;
        let raw = data.pages.get(cid).ok_or("non-directory lookup")?;
        let local = held.contains(cid);
        if !seen.insert(cid)
            || lookup.raw.as_ref() != Some(raw)
            || lookup.telemetry.local_hits != u64::from(local)
            || lookup.telemetry.remote_fetches != u64::from(!local)
            || lookup.attempts != u64::from(!local)
        {
            return Err(format!("invalid directory access at {cid}").into());
        }
        path.update(cid.as_canonical_bytes());
        metadata += raw.len();
        if local {
            local_hits += 1;
        } else {
            if remote.next() != Some(cid) {
                return Err(format!("unexpected directory request for {cid}").into());
            }
            tx += GetObjectRequest::new(cid.clone()).encode().len() as u64;
            rx += raw.len() as u64;
            if cache_bytes + raw.len() as u64 <= READER_BUDGET {
                held.insert(cid.clone());
                cache_bytes += raw.len() as u64;
            }
        }
    }
    let round_trips = after.requests_succeeded - before.requests_succeeded;
    let work = reader.work();
    if remote.next().is_some()
        || work.pages_read != lookups.len()
        || work.metadata_bytes != metadata
        || round_trips != calls.len() as u64
        || after.requests_sent - before.requests_sent != round_trips
        || after.tx_bytes - before.tx_bytes != tx
        || after.rx_bytes - before.rx_bytes != rx
        || session.ctx.store().live_object_cids() != held
        || session.ctx.store().usage_snapshot().live_object_bytes != cache_bytes
    {
        return Err("directory cost, trace or reader cache mismatch".into());
    }
    Ok(Sample {
        latency_ns,
        round_trips,
        tx,
        rx,
        local_hits,
        cache_bytes,
        path_hash: format!("{:x}", path.finalize()),
        work,
    })
}

#[derive(PartialEq, Eq)]
struct Run {
    trace: TraceFingerprint,
    operations: Vec<[Sample; 2]>,
}

fn run(
    seed: u64,
    config: &HostConfig,
    transport: TransportKind,
    publication: &Arc<Publication>,
) -> Result<Run, Error> {
    let mut sim = Simulator::new(SimConfig::new(seed).with_trace_mode(TraceMode::FingerprintOnly));
    let source = sim.add_host(config.clone())?;
    let publisher = host(&source, 0, CACHE)?;
    let store = source.store().clone();
    let data = Arc::clone(publication);
    sim.block_on(async move {
        for (cid, raw) in &data.pages {
            store.put_object(cid, Arc::clone(raw)).await?;
        }
        store.flush().await
    })??;
    if !source.register_handler(publisher.peer_handler()) {
        return Err("could not register catalog publisher".into());
    }
    let log = Arc::new(ReadLog::new(source.host_id()));
    sim.add_fault_hook(log.clone());
    let mut operations = Vec::new();
    for i in 0..publication.probes.len() {
        let ctx = sim.add_host(HostConfig {
            storage_budget_bytes: READER_BUDGET,
            ..config.clone()
        })?;
        let id = ctx.host_id();
        let session = Session::new(ctx, &source, &log, transport, 0, CACHE)?;
        let data = Arc::clone(publication);
        let pair = sim.block_on(async move {
            let probe = &data.probes[i];
            let cold = query(&session, &data, probe).await?;
            let warm = query(&session, &data, probe).await?;
            session.reader.shutdown();
            if cold.local_hits != 0
                || cold.work != warm.work
                || cold.path_hash != warm.path_hash
                || (cold.cache_bytes == cold.rx && warm.round_trips > 0)
            {
                return Err::<_, Error>("invalid cold/warm directory pair".into());
            }
            Ok([cold, warm])
        })??;
        operations.push(pair);
        sim.depart_host(id)?;
    }
    publisher.shutdown();
    Ok(Run {
        trace: sim.trace_fingerprint(),
        operations,
    })
}

pub(super) fn measure(
    data: Arc<Publication>,
    seeds: &[u64],
    text: &mut String,
) -> Result<Json, Error> {
    let mut profiles = BTreeMap::new();
    for (name, transport) in PROFILES {
        let (hash, config) = broadband(name, PUBLISHER_BUDGET)?;
        let mut runs = Vec::new();
        let mut observations = Vec::new();
        for &seed in seeds {
            let replay = || {
                run(seed, &config, transport, &data).map_err(|e| format!("{name} seed {seed}: {e}"))
            };
            let first = replay()?;
            if first != replay()? {
                return Err(format!("{name} seed {seed}: directory replay mismatch").into());
            }
            let mut operations = Vec::new();
            for (probe, [cold, warm]) in data.probes.iter().zip(&first.operations) {
                operations.push(cold.json(data.layout, probe, "cold"));
                operations.push(warm.json(data.layout, probe, "warm"));
            }
            observations.push(object([
                ("seed", Json::uint(seed)),
                ("trace_fingerprint", Json::string(first.trace.to_hex())),
                ("operations", Json::Array(operations)),
            ]));
            runs.push(first);
        }
        let mut summary = Vec::new();
        for (i, probe) in data.probes.iter().enumerate() {
            let (edit, objects, bytes) = probe.rewrites();
            let suffix = edit.map(|index| format!("[{index}]")).unwrap_or_default();
            for (j, phase) in ["cold", "warm"].into_iter().enumerate() {
                let times: Vec<_> = runs.iter().map(|r| r.operations[i][j].latency_ns).collect();
                let p50 = nearest_rank_u64(&times, 50).ok_or("missing paired seed")?;
                let p95 = nearest_rank_u64(&times, 95).ok_or("missing paired seed")?;
                let sample = &runs[0].operations[i][j];
                if runs.iter().any(|r| {
                    let other = &r.operations[i][j];
                    (other.round_trips, other.tx, other.rx, other.work)
                        != (sample.round_trips, sample.tx, sample.rx, sample.work)
                }) {
                    return Err("directory costs changed across lossless seeds".into());
                }
                writeln!(
                    text,
                    "{name} {}{suffix} {phase} {:.3} {:.3} {} {} {} {objects} {bytes}",
                    probe.operation(),
                    nanos_to_ms(p50),
                    nanos_to_ms(p95),
                    sample.round_trips,
                    sample.tx + sample.rx,
                    sample.work.metadata_bytes
                )?;
                summary.push(object([
                    ("operation", Json::string(probe.operation())),
                    ("probe_index", Json::uint(i as u64)),
                    ("edit_index", Json::opt_uint(edit)),
                    ("phase", Json::string(phase)),
                    ("verified", Json::uint(times.len() as u64)),
                    ("p50_ns", Json::uint(p50)),
                    ("p95_ns", Json::uint(p95)),
                ]));
            }
        }
        profiles.insert(
            name.into(),
            object([
                ("link_profile_sha256", Json::string(hash)),
                ("runs", Json::Array(observations)),
                ("summary", Json::Array(summary)),
            ]),
        );
    }
    Ok(Json::Object(profiles))
}
