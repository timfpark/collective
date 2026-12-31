//! Empty one-shot and independent browsing caches. Use the oracle only to
//! audit the result, path and injected failure, never to select a child.

use std::sync::Arc;

use collective_fs::draft::reader::{PageSource, ReadError as FsError};
use collective_host::{CachePolicy, PeerClientError, ReadError};
use collective_object::{Cid, ObjectRef};
use collective_sim::{HostContext, Simulator};
use collective_storage::{LocalStore, LocalStoreError};
use collective_transport::{TransportError, TransportKind};

use super::super::reads::{PHASES, object_fault};
use super::super::{Answer, Fault, ready};
use super::{Json, Result, Trial, count, network::client, object, ratio};
use crate::filesystem::{ReadLog, Session};
use crate::runner::during;
use crate::traffic::{Origin, Probe};

#[derive(Default)]
pub(super) struct Observations {
    pub rows: Vec<Json>,
    pub tx: u64,
    pub cache_ns: u128,
}

struct Cache<'a> {
    session: &'a Session,
    byte_ns: &'a mut u128,
}

impl PageSource for Cache<'_> {
    type Bytes = Arc<[u8]>;
    type Error = ReadError;

    async fn fetch_page(
        &mut self,
        cid: &Cid,
        _: &[Cid],
    ) -> std::result::Result<Self::Bytes, FsError<ReadError>> {
        let clock = self.session.reader.clock();
        let at = clock.now().as_nanos();
        let prior = self.session.ctx.store().usage_snapshot().durable_bytes();
        let result = self.session.fetch(cid).await;
        *self.byte_ns += u128::from(prior) * u128::from(clock.now().as_nanos() - at);
        result.map_err(|source| FsError::Fetch {
            cid: cid.clone(),
            source,
        })
    }
}

async fn clear(session: &Session) -> Result<()> {
    let store = session.ctx.store();
    for cid in store.live_object_cids() {
        store.delete_object(&cid).await?;
    }
    store.flush().await?;
    if store.usage_snapshot().live_bytes() != 0 || store.usage_snapshot().durable_bytes() != 0 {
        return Err("reader did not start empty".into());
    }
    Ok(())
}

async fn measure(
    trial: &Trial,
    session: &Session,
    publisher: &HostContext,
    target: usize,
    phase: usize,
    observations: &mut Observations,
) -> Result<()> {
    let index = if phase == 1 {
        trial.input.listings[target]
    } else {
        target
    };
    let request = &trial.input.w.requests[index];
    let expected = trial.paths[index].as_ref().ok_or("unsupported read")?;
    let fault = if phase == 0 { request.fault } else { None };
    let store = session.ctx.store();
    let mut held = store.durable_object_cids();
    if (phase < 2 && !held.is_empty()) || store.live_object_cids() != held {
        return Err("unexpected reader cache state".into());
    }
    let clock = session.reader.clock();
    let start = clock.now().as_nanos();
    let before = session.ctx.transport().telemetry();
    let provider = publisher.transport().telemetry().tx_bytes;
    let mut first = None;
    let mut fetch = Cache {
        session,
        byte_ns: &mut observations.cache_ns,
    };
    let pin = trial.citation(request)?;
    let root = if trial.arm.policy().private {
        let raw = fetch.fetch_page(pin, &[]).await?;
        trial.grants.open(trial.arm.recipients, pin, &raw)?
    } else {
        ObjectRef::public(pin.clone())
    };
    let result = trial
        .arm
        .policy()
        .answer(root, &request.path, &request.op, fetch, || {
            first = Some(clock.now().as_nanos() - start)
        })
        .await;
    let ns = clock.now().as_nanos() - start;
    let after = session.ctx.transport().telemetry();
    let tx =
        after.tx_bytes - before.tx_bytes + (publisher.transport().telemetry().tx_bytes - provider);
    let lookups = session.log.take_lookups();
    let calls = session.log.take_requests(&session.ctx, session.transport)?;
    if lookups.iter().map(|l| &l.cid).ne(expected)
        || after.requests_sent - before.requests_sent != calls.len() as u64
    {
        return Err("reader departed from the planned path or call ledger".into());
    }
    let mut planned = Vec::new();
    let failed = matches!(fault, Some(Fault::Missing | Fault::Corrupt));
    for lookup in &lookups {
        let cid = &lookup.cid;
        if !held.contains(cid) {
            planned.push(cid);
            if fault == Some(Fault::DropOnce) && Some(cid) == expected.last() {
                planned.push(cid);
            }
        }
        if let Some(raw) = &lookup.raw {
            if raw != &trial.objects[cid] {
                return Err("unverified bytes reached application".into());
            }
            held.insert(cid.clone());
        } else if !failed || Some(cid) != expected.last() {
            return Err("unexpected failed lookup".into());
        }
    }
    if calls.iter().ne(planned)
        || store.durable_object_cids() != held
        || store.live_object_cids() != held
        || !store.usage_snapshot().is_within_budget()
        || (phase == 3 && (before != after || tx != 0 || ns != 0))
    {
        return Err("wrong call, retry, cache, budget or retained traffic".into());
    }
    let (status, useful) = if failed {
        let Some(FsError::Fetch {
            cid,
            source: ReadError::FetchFailed { last_error, .. },
        }) = result
            .as_ref()
            .err()
            .and_then(|e| e.downcast_ref::<FsError<ReadError>>())
        else {
            return Err("fault did not fail at the expected boundary".into());
        };
        if Some(cid) != expected.last() || held.contains(cid) {
            return Err("failed bytes retained".into());
        }
        match (fault, last_error) {
            (Some(Fault::Missing), PeerClientError::Transport(TransportError::NotFound)) => {
                ("unavailable", 0)
            }
            (Some(Fault::Corrupt), PeerClientError::IntegrityMismatch { .. }) => {
                ("corrupt_rejected", 0)
            }
            _ => return Err("wrong fault outcome".into()),
        }
    } else {
        let answer = result?;
        if answer != request.expected {
            return Err("read differs from filesystem oracle".into());
        }
        let useful = if let Answer::Bytes(bytes) = answer {
            bytes.len() as u64
        } else {
            0
        };
        ("verified", useful)
    };
    observations.tx += tx;
    let timed = !failed && !calls.is_empty();
    observations.rows.push(object([
        ("target_index", count(target)),
        ("request_index", count(index)),
        ("phase", Json::string(PHASES[phase].0)),
        (
            "operation",
            Json::string(trial.input.case.operation(request)),
        ),
        ("status", Json::string(status)),
        ("useful_bytes", Json::uint(useful)),
        ("wire_bytes", Json::uint(tx)),
        ("wire_per_useful_byte", ratio(tx, useful)),
        ("requests", count(calls.len())),
        ("elapsed_ns", Json::uint(ns)),
        (
            "first_verified_ns",
            Json::opt_uint(timed.then_some(first.unwrap_or(ns))),
        ),
        (
            "throughput_bytes_s",
            Json::opt_float(
                (timed && useful > 0 && ns > 0).then(|| useful as f64 * 1e9 / ns as f64),
            ),
        ),
    ]));
    Ok(())
}

pub(super) fn run(
    sim: &mut Simulator,
    trial: &Arc<Trial>,
    probe: &Probe,
    publisher: &HostContext,
    cold: &HostContext,
    browse: &HostContext,
    transport: TransportKind,
) -> Result<Observations> {
    let log = Arc::new(ReadLog::new(publisher.host_id()));
    let hook = sim.add_fault_hook(log.clone());
    let session = |ctx: &HostContext| -> Result<Session> {
        Ok(Session::with_host(
            ctx.clone(),
            publisher,
            &log,
            transport,
            client(ctx, probe, CachePolicy::OpportunisticDurable)?,
        ))
    };
    let sessions = [session(cold)?, session(browse)?];
    let mut observations = Observations::default();
    for (index, request) in trial.input.w.requests.iter().enumerate() {
        let Some(path) = &trial.paths[index] else {
            continue;
        };
        let fault = request.fault.map(|fault| {
            sim.add_fault_hook(object_fault(
                cold.host_id(),
                path.last().expect("nonempty path").clone(),
                fault,
                Default::default(),
            ))
        });
        let readers = sessions.clone();
        let provider = publisher.clone();
        let trial = Arc::clone(trial);
        let visit = sim
            .block_on(async move {
                let mut obs = Observations::default();
                for phase in 0..PHASES.len() {
                    let reader = &readers[usize::from(phase != 0)];
                    let origin = Origin::Read {
                        seq: (index * PHASES.len() + phase) as u64,
                        eligible: true,
                    };
                    during(
                        origin,
                        measure(&trial, reader, &provider, index, phase, &mut obs),
                    )
                    .await?;
                    if phase == 0 || phase == 3 {
                        clear(reader).await?;
                    }
                }
                Ok::<_, super::Error>(obs)
            })?
            .map_err(|e| format!("request {index}: {e}"))?;
        if fault.is_some_and(|id| !sim.remove_fault_hook(id)) {
            return Err("lost read fault".into());
        }
        observations.tx += visit.tx;
        observations.cache_ns += visit.cache_ns;
        observations.rows.extend(visit.rows);
    }
    for reader in sessions {
        reader.reader.shutdown();
    }
    if !sim.remove_fault_hook(hook) {
        return Err("lost read log".into());
    }
    Ok(observations)
}

/// No host or service handle. Restore the credential independently and
/// re-open every citation, including the original faults, from durable bytes.
pub(super) fn recover(trial: &Trial, device: &HostContext) -> Result<usize> {
    let store = device.store();
    let mut checked = 0;
    let mut roots = std::collections::BTreeMap::new();
    for (request, path) in trial.input.w.requests.iter().zip(&trial.paths) {
        if path.is_none() {
            continue;
        }
        let pin = trial.citation(request)?;
        if !roots.contains_key(pin) {
            let root = if trial.arm.policy().private {
                let raw = store.get_durable_object(pin).ok_or("lost recovery grant")?;
                trial.grants.open(trial.arm.recipients, pin, &raw)?
            } else {
                ObjectRef::public(pin.clone())
            };
            roots.insert(pin.clone(), root);
        }
        let answer = ready(trial.arm.policy().answer(
            roots[pin].clone(),
            &request.path,
            &request.op,
            async |cid: &Cid| {
                store
                    .get_durable_object(cid)
                    .ok_or(LocalStoreError::UnavailableLocally)
            },
            || {},
        ))?;
        if answer != request.expected {
            return Err("restored citation differs from oracle".into());
        }
        checked += 1;
    }
    if roots.len() != trial.steps.len() && trial.arm.policy().private {
        return Err("not every private edition was restored".into());
    }
    Ok(checked)
}
