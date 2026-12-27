//! Check the reader against the scenario, never the other way around. An
//! unexpected session fails the run even if a later attempt would be correct.

use std::collections::BTreeMap;

use collective_object::Cid;
use collective_sim::{HostId, ScopedEventKind, Simulator};
use collective_transport::{CallKind, ContactScope};

use super::evidence::transport;
use super::network::UPDATE;
use super::reader::{MAX_REPLY, MAX_RETRIES, MAX_UPDATE_BYTES, MAX_UPDATES, Observation, Outcome};
use super::{Case, DEADLINE, Error, Plan, RETURN};

#[derive(Default, PartialEq, Eq)]
pub(super) struct Traffic {
    pub dials: u64,
    pub wire_bytes: u64,
    pub update_bytes: u64,
    pub update_messages: u64,
    pub retries: u64,
}

fn check_identity(plan: &Plan, observation: &Observation) -> Result<(), Error> {
    if observation.end > DEADLINE {
        return Err("return exceeded its deadline".into());
    }
    let Outcome::Verified(v) = &observation.outcome else {
        return Ok(());
    };
    let expected = plan
        .service
        .as_ref()
        .ok_or("verified a withdrawn service")?;
    let (lineage, previous) = if plan.case == Case::Reintroduced {
        (&expected.body().subject.peer_id, None)
    } else {
        (
            &plan.inputs.initial.body().subject.peer_id,
            Some(observation.original_service),
        )
    };
    if !plan.case.eligible()
        || v.server != expected.body().subject
        || v.revision.revision != expected.body().revision
        || v.revision.body_id != expected.id
        || &v.lineage != lineage
        || v.previous_service != previous
        || !(RETURN..DEADLINE).contains(&v.at)
    {
        return Err("false continuity or invalid verification time".into());
    }
    Ok(())
}

pub(super) fn check_stores(sim: &Simulator, owner: HostId, pin: &Cid) -> Result<(), Error> {
    for id in sim.host_ids() {
        let store = sim.host_store(id)?;
        let usage = store.usage_snapshot();
        if !usage.is_within_budget() || usage.has_unflushed_changes {
            return Err("unflushed or over-budget reconnect store".into());
        }
        let pins = store.durable_pinned_cids();
        if pins.len() != usize::from(id == owner)
            || (id == owner && (!pins.contains(pin) || !store.contains_durable_object(pin)))
        {
            return Err("unexpected pin set or lost pinned bytes".into());
        }
        for cid in store.durable_object_cids() {
            cid.verify_raw_bytes(
                &store
                    .get_durable_object(&cid)
                    .ok_or("missing durable bytes")?,
            )?;
        }
    }
    Ok(())
}

pub(super) fn check(
    sim: &Simulator,
    plan: &Plan,
    observation: &mut Observation,
    laptop: HostId,
    source: HostId,
) -> Result<Traffic, Error> {
    check_identity(plan, observation)?;
    check_stores(sim, laptop, &observation.pin)?;
    let scope = plan.inputs.initial.body().subject.scope;
    let forwarder = &plan.inputs.forwarder.body().subject;
    let mut traffic = Traffic::default();
    let mut calls = BTreeMap::new();
    let mut established = false;
    let mut feed = None;
    let mut total_tx = 0;
    for event in sim.scoped_events() {
        if let ScopedEventKind::Wire { tx_bytes, .. } = event.kind {
            total_tx += tx_bytes;
        }
        if event.at < RETURN {
            continue;
        }
        match event.kind {
            ScopedEventKind::Dial {
                from,
                scope: pool,
                transport: path,
                ..
            } => {
                if from != laptop || pool != scope || path != transport(scope) {
                    return Err("return dial outside its pool".into());
                }
                traffic.dials += 1;
            }
            ScopedEventKind::Established {
                scope: pool,
                role,
                server,
                caller,
            } => {
                if pool != scope || (matches!(scope, ContactScope::Private(_)) && caller.is_none())
                {
                    return Err("invalid scoped admission".into());
                }
                if server == forwarder.peer_id && role == forwarder.role {
                    feed = Some(event.session);
                    continue;
                }
                let Outcome::Verified(v) = &observation.outcome else {
                    return Err("unexpected session on an unsuccessful return".into());
                };
                if established
                    || v.server.peer_id != server
                    || v.server.role != role
                    || event.at != v.at
                {
                    return Err("accepting service disagrees with verified return".into());
                }
                established = true;
            }
            ScopedEventKind::Transfer {
                call,
                op,
                kind,
                transport: path,
            } => {
                if path != transport(scope) {
                    return Err("return transfer on wrong transport".into());
                }
                if op == UPDATE && kind == Some(CallKind::Request) && feed == Some(event.session) {
                    calls.insert(call, calls.len());
                } else if op.as_str() != "sim.session" || kind.is_some() {
                    return Err("unexpected reconnect operation".into());
                }
            }
            ScopedEventKind::Wire {
                call,
                host,
                tx_bytes,
                ..
            } => {
                traffic.wire_bytes += tx_bytes;
                if let Some(&index) = calls.get(&call) {
                    let pull = observation
                        .pulls
                        .get_mut(index)
                        .ok_or("unrecorded update call")?;
                    if host == laptop {
                        pull.request_bytes += tx_bytes;
                    } else if host == source {
                        pull.reply_bytes += tx_bytes;
                    } else {
                        return Err("unexpected update sender".into());
                    }
                }
            }
            _ => {}
        }
    }
    let mut previous = None;
    for pull in &observation.pulls {
        traffic.retries += u64::from(previous == Some(pull.cursor));
        previous = Some(pull.cursor);
        if pull.request_bytes != 1 || pull.reply_bytes > MAX_REPLY as u64 {
            return Err("invalid update frame charge".into());
        }
        traffic.update_messages += 1 + u64::from(pull.reply_bytes > 0);
        traffic.update_bytes += pull.request_bytes + pull.reply_bytes;
    }
    let telemetry = sim.network_telemetry();
    let update_tx = telemetry
        .per_operation_totals()
        .get(&UPDATE)
        .map_or(0, |t| t.tx_bytes);
    if established != matches!(observation.outcome, Outcome::Verified(_))
        || total_tx != telemetry.total_tx_bytes()
        || traffic.update_bytes != update_tx
        || traffic.update_bytes > MAX_UPDATE_BYTES
        || calls.len() != observation.pulls.len()
        || calls.len() > usize::from(MAX_UPDATES + MAX_RETRIES)
        || traffic.retries > u64::from(MAX_RETRIES)
        || sim.active_transfer_count() != 0
        || sim.active_tor_circuit_count() != 0
    {
        return Err("reconnect session, update budget or wire accounting mismatch".into());
    }
    Ok(traffic)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reconnect::{Arm, Network, STORAGE_BYTES, run};
    use collective_sim::HostConfig;

    fn direct() -> Network {
        Network {
            scope: ContactScope::PublicDirect,
            config: HostConfig::new(STORAGE_BYTES),
            cohort: "test",
        }
    }

    #[test]
    fn even_a_live_proof_of_the_old_revision_cannot_win_the_move() {
        let network = direct();
        let mut plan = Plan::new(network.scope, Case::Reassigned);
        // Inject a second listener still able to prove the original contact.
        // The laptop has not seen the move yet; the independent oracle has.
        plan.tenant = Some(plan.inputs.initial.clone());
        let error = run(&network, &plan, 1000, Arm::Scoped, false)
            .err()
            .expect("accepted stale listener");
        assert!(error.to_string().contains("false continuity"), "{error}");
    }

    #[test]
    fn a_correct_replacement_key_cannot_inherit_the_lost_keys_service() {
        let network = direct();
        let plan = Plan::new(network.scope, Case::Reintroduced);
        let mut sample = run(&network, &plan, 1000, Arm::Fixed, false)
            .unwrap()
            .observation;
        let Outcome::Verified(v) = &mut sample.outcome else {
            panic!("replacement was not verified")
        };
        v.previous_service = Some(sample.original_service);
        assert!(check_identity(&plan, &sample).is_err());
    }
}
