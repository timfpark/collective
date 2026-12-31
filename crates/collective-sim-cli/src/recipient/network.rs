//! A blind backup follows verified links, pins and flushes, then restarts.
//! A clean store retrieves the new edition from that backup, not the writer.

use std::collections::{BTreeMap, BTreeSet};

use collective_host::{CachePolicy, Host, OP_GET_OBJECT};
use collective_object::{Cid, EncodedObject};
use collective_sim::{HostConfig, HostContext, Simulator};

use super::{Archive, Json, Result, count, object};
use crate::read_sim::{Links, host};

pub(super) const BUDGET: u64 = 8 << 20;
type Root = (&'static str, Cid);

async fn retain(reader: &Host, ctx: &HostContext, root: &Cid) -> Result<Json> {
    let start = reader.clock().now();
    let before = ctx.transport().telemetry();
    let store = ctx.store();
    let previous = store.usage_snapshot().durable_object_bytes;
    let mut pending = vec![root.clone()];
    let mut seen = BTreeSet::new();
    let mut bytes = 0;
    let mut hits = 0;
    while let Some(cid) = pending.pop() {
        if !seen.insert(cid.clone()) {
            continue;
        }
        let fetched = reader.fetch_object_bytes(&cid).await?;
        pending.extend_from_slice(fetched.links());
        bytes += fetched.raw_bytes.len();
        hits += fetched.telemetry.local_hits;
    }
    reader.store().pin_object(root).await?;
    reader.store().flush().await?;
    let usage = store.usage_snapshot();
    let after = ctx.transport().telemetry();
    let requests = after.requests_sent - before.requests_sent;
    if !usage.is_within_budget()
        || !seen.iter().all(|cid| store.contains_durable_object(cid))
        || !store.durable_pinned_cids().contains(root)
        || requests + hits != seen.len() as u64
        || requests != after.requests_succeeded - before.requests_succeeded
        || after.per_operation.keys().any(|op| op != &OP_GET_OBJECT)
    {
        return Err("incomplete backup or unexpected grant traffic".into());
    }
    let sent = after.tx_bytes - before.tx_bytes;
    let received = after.rx_bytes - before.rx_bytes;
    let added = usage
        .durable_object_bytes
        .checked_sub(previous)
        .ok_or("backup lost retained bytes")?;
    if received != added {
        return Err("GetObject responses disagree with retained bytes".into());
    }
    Ok(object([
        ("closure_objects", count(seen.len())),
        ("closure_bytes", count(bytes)),
        ("local_hits", Json::uint(hits)),
        ("round_trips", Json::uint(requests)),
        ("request_bytes", Json::uint(sent)),
        ("response_bytes", Json::uint(received)),
        ("wire_bytes", Json::uint(sent + received)),
        (
            "virtual_ns",
            Json::uint(reader.clock().now().as_nanos() - start.as_nanos()),
        ),
        ("new_object_bytes", Json::uint(added)),
        (
            "retained_object_bytes",
            Json::uint(usage.durable_object_bytes),
        ),
        (
            "retained_metadata_bytes",
            Json::uint(usage.durable_metadata_bytes),
        ),
    ]))
}

fn copy(
    sim: &mut Simulator,
    config: &HostConfig,
    from: &HostContext,
    roots: &[Root],
) -> Result<(HostContext, Archive, Json)> {
    let ctx = sim.add_host(config.clone())?;
    let reader = host(&ctx, 0, CachePolicy::Opportunistic)?;
    reader.set_known_peers([from.peer_id().clone()]);
    let id = ctx.host_id();
    let requested = roots.to_vec();
    let rows = sim.block_on(async move {
        let mut rows = BTreeMap::new();
        for (label, cid) in requested {
            rows.insert(label.to_owned(), retain(&reader, &ctx, &cid).await?);
        }
        reader.shutdown();
        Ok::<_, super::Error>(Json::Object(rows))
    })??;
    let restarted = sim.crash_and_restart_host(id)?;
    let store = restarted.store();
    if store.durable_pinned_cids() != roots.iter().map(|(_, cid)| cid.clone()).collect() {
        return Err("lost a grant pin on restart".into());
    }
    // Leave the source reachable so a cache miss cannot masquerade as
    // an offline read. The subsequent application checks get only this map.
    let local = host(&restarted, 0, CachePolicy::Disabled)?;
    local.set_known_peers([from.peer_id().clone()]);
    let inventory = store.durable_object_cids();
    let before = restarted.transport().telemetry();
    let archive = sim.block_on(async move {
        let mut archive = Archive::new();
        for cid in inventory {
            let fetched = local.fetch_object_bytes(&cid).await?;
            if fetched.telemetry.local_hits != 1 {
                return Err("missing local object after restart".into());
            }
            archive.insert(cid, fetched.raw_bytes);
        }
        local.shutdown();
        Ok::<_, super::Error>(archive)
    })??;
    if before != restarted.transport().telemetry() {
        return Err("reopening retained bytes sent traffic".into());
    }
    Ok((restarted, archive, rows))
}

fn run(
    config: &HostConfig,
    seed: u64,
    objects: &[EncodedObject],
    roots: &[Root],
) -> Result<(Json, Archive, Archive)> {
    let mut sim = Simulator::with_seed(seed);
    let source = sim.add_host(config.clone())?;
    let writer = host(&source, 0, CachePolicy::Disabled)?;
    let pins: Vec<_> = roots.iter().map(|(_, cid)| cid.clone()).collect();
    let batch = objects.to_vec();
    let writer = sim.block_on(async move {
        writer.write_objects(batch, &pins).await?;
        Ok::<_, super::Error>(writer)
    })??;
    if !source.register_handler(writer.peer_handler()) {
        return Err("could not start simulated backup".into());
    }
    let (backup, retained, updates) = copy(&mut sim, config, &source, roots)?;
    if retained.len() != objects.len()
        || objects
            .iter()
            .any(|o| retained.get(o.cid()).map(AsRef::as_ref) != Some(o.raw_bytes()))
    {
        return Err("backup differs from published objects".into());
    }
    sim.crash_host(source.host_id())?;
    let helper = host(&backup, 0, CachePolicy::Disabled)?;
    if !backup.register_handler(helper.peer_handler()) {
        return Err("could not start simulated recovery".into());
    }
    let (_, latest) = roots.last().ok_or("missing recovery root")?;
    let (_, recovered, restore) = copy(&mut sim, config, &backup, &[("latest", latest.clone())])?;
    helper.shutdown();
    let row = object([
        ("seed", Json::uint(seed)),
        (
            "trace_fingerprint",
            Json::string(sim.trace_fingerprint().to_hex()),
        ),
        ("backup", updates),
        ("recovery", restore),
    ]);
    Ok((row, retained, recovered))
}

pub(super) fn replay(
    links: &Links,
    seeds: &[u64],
    objects: &[EncodedObject],
    roots: &[Root],
) -> Result<(Json, Archive, Archive)> {
    let mut profiles = BTreeMap::new();
    let mut copies = None;
    for (name, _) in links.profiles() {
        let (_, config) = links.broadband(name, BUDGET)?;
        let mut runs = Vec::new();
        for &seed in seeds {
            let first = run(&config, seed, objects, roots)?;
            if first != run(&config, seed, objects, roots)? {
                return Err("recipient transfer replay mismatch".into());
            }
            let (row, retained, recovered) = first;
            if let Some((a, b)) = &copies {
                if a != &retained || b != &recovered {
                    return Err("retained or recovered bytes differ across runs".into());
                }
            } else {
                copies = Some((retained, recovered));
            }
            runs.push(row);
        }
        profiles.insert(name.into(), Json::Array(runs));
    }
    let (retained, recovered) = copies.ok_or("missing recipient simulations")?;
    Ok((Json::Object(profiles), retained, recovered))
}
