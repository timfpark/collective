//! Check the actual routes, proof tickets and complete frame layouts. A
//! well-placed marker scan alone cannot rule out a new one-bit pin field.

use std::collections::{BTreeMap, BTreeSet};

use collective_host::contact::history::SignedUpdate;
use collective_host::{
    AnnounceRootRequest, AnnounceRootResponse, GetObjectRequest, GetShardObjectsRequest,
    OP_ANNOUNCE_ROOT, OP_GET_OBJECT, OP_GET_SHARD_OBJECTS, decode_shard_object_stream_frame,
};
use collective_object::{Cid, FormatPolicy, ObjectBounds, verify_and_decode_envelope};
use collective_sim::{
    FaultCallContext, HostId, ScopedCapture, ScopedFrame, ScopedFrameKind as Kind, ScopedLookup,
};
use collective_transport::{
    Bytes, CallKind, ClientRole, ContactScope, ProofDirection, SessionBinding, SessionTarget,
    TransportKind,
};

use super::events::Call;
use super::roles::Edition;
use super::{
    Activity, COVERAGE, Check, Checks, Coverage, DIRECT, Error, IDENTITY, ISOLATION, KEY, Notice,
    PRIVATE, Rules, Window,
};
use crate::reconnect::evidence::transport;
use crate::reconnect::network::UPDATE;

impl Window {
    pub(super) fn label(&self) -> &'static str {
        match self.server.scope {
            ContactScope::PublicDirect => "direct",
            ContactScope::PublicTorOnly => "tor-only",
            ContactScope::Private(_) => "private",
        }
    }
}

fn matches_target(notice: &Notice, target: &SessionTarget) -> bool {
    let body = notice.body();
    body.subject == target.server
        && body.revision == target.revision.revision
        && notice.id == target.revision.body_id
        && body.endpoints.contains(&target.endpoint)
}

impl Rules {
    fn member(&self, scope: ContactScope, host: HostId, checks: &mut Checks) -> Check {
        if matches!(scope, ContactScope::Private(_)) {
            let pool = self.members.get(&scope).ok_or(COVERAGE)?;
            checks.require(PRIVATE, pool.contains(&host))?;
        }
        Ok(())
    }

    pub(super) fn check_routes(
        &self,
        capture: &ScopedCapture,
        checks: &mut Checks,
    ) -> Result<(), Error> {
        if self.listeners.len() != capture.listeners.len()
            || self.windows.len() != capture.lookups.len()
        {
            return Err(format!("{COVERAGE}: listener or lookup").into());
        }
        // Compare raw material, not scope-qualified map keys or host slots.
        // Address reassignment within a pool is not identity continuity.
        let mut names = BTreeMap::new();
        for notice in &self.docs.issued {
            let body = notice.body();
            let owner = (body.subject.scope, body.subject.role);
            let mut bind = |bytes: &[u8]| -> Check {
                if names
                    .insert(bytes.to_vec(), owner)
                    .is_some_and(|prior| prior != owner)
                {
                    return Err(IDENTITY);
                }
                Ok(())
            };
            bind(body.subject.peer_id.as_bytes())?;
            bind(&body.verification_key)?;
            for endpoint in &body.endpoints {
                if endpoint.descriptor.kind() != transport(body.subject.scope) {
                    return Err(IDENTITY.into());
                }
                bind(endpoint.descriptor.as_bytes())?;
                if let Some(adapter) = &endpoint.adapter_id {
                    bind(adapter)?;
                }
            }
            if let SignedUpdate::Rotation { transition, .. } = &notice.update {
                if (transition.successor.scope, transition.successor.role) != owner {
                    return Err(IDENTITY.into());
                }
                bind(transition.successor.peer_id.as_bytes())?;
                bind(&transition.successor_key)?;
            }
        }
        for ((host, notice), (actual, target)) in self.listeners.iter().zip(&capture.listeners) {
            self.member(notice.body().subject.scope, *actual, checks)?;
            if actual != host || !matches_target(notice, target) {
                return Err(format!("{IDENTITY}: listener on host {actual}").into());
            }
        }
        for (i, (window, lookup)) in self.windows.iter().zip(&capture.lookups).enumerate() {
            let mut check = || -> Check {
                let scope = window.server.scope;
                self.member(scope, lookup.from, checks)?;
                if let Activity::Read(data) | Activity::Publish(data) = &window.activity
                    && data.scope != scope
                {
                    return Err(if matches!(data.scope, ContactScope::Private(_)) {
                        PRIVATE
                    } else {
                        ISOLATION
                    });
                }
                if scope != ContactScope::PublicDirect
                    && lookup.target.endpoint.descriptor.kind() == TransportKind::DirectTcp
                {
                    return Err(DIRECT);
                }
                if names.contains_key(lookup.client.peer_id.as_bytes())
                    || lookup.target.server != window.server
                    || lookup.target.revision != window.revision
                    || !self
                        .docs
                        .issued
                        .iter()
                        .any(|n| matches_target(n, &lookup.target))
                {
                    return Err(IDENTITY);
                }
                if let Some((id, actual)) = &lookup.resolved {
                    self.member(scope, *id, checks)?;
                    if actual.server.scope != scope
                        || actual.endpoint != lookup.target.endpoint
                        || !capture
                            .listeners
                            .iter()
                            .any(|(h, t)| h == id && t == actual)
                    {
                        return Err(IDENTITY);
                    }
                }
                Ok(())
            };
            check().map_err(|reason| format!("{reason}: {} lookup {i}", window.label()))?;
        }
        Ok(())
    }

    pub(super) fn check_bytes(
        &self,
        scope: ContactScope,
        bytes: &[u8],
        checks: &mut Checks,
    ) -> Check {
        let contains = |value: &[u8]| bytes.windows(value.len()).any(|w| w == value);
        if !self.keys.is_empty() {
            checks.require(KEY, !self.keys.iter().any(|key| contains(key.as_bytes())))?;
        }
        for data in self.editions.iter().filter(|e| e.scope != scope) {
            if contains(data.shard.as_canonical_bytes())
                || data
                    .cids
                    .iter()
                    .any(|cid| contains(cid.as_canonical_bytes()))
            {
                return Err(if matches!(data.scope, ContactScope::Private(_)) {
                    PRIVATE
                } else {
                    IDENTITY
                });
            }
        }
        for notice in &self.docs.issued {
            let body = notice.body();
            if body.subject.scope != scope
                && matches!(body.subject.scope, ContactScope::Private(_))
                && (contains(body.subject.peer_id.as_bytes())
                    || contains(&body.verification_key)
                    || body
                        .endpoints
                        .iter()
                        .any(|e| contains(e.descriptor.as_bytes())))
            {
                return Err(PRIVATE);
            }
        }
        Ok(())
    }
}

impl Call {
    fn account(&self, frames: &[&ScopedFrame], dropped: bool) -> Check {
        let (first, rest) = frames.split_first().ok_or(COVERAGE)?;
        let sent = first.bytes.len() as u64;
        let returned = rest.iter().map(|f| f.bytes.len() as u64).sum();
        let chunks = rest
            .iter()
            .filter(|f| f.kind == Kind::Chunk)
            .map(|f| f.bytes.len() as u64);
        if self.tx != [sent, returned]
            || self.rx != [returned, if dropped { 0 } else { sent }]
            || !chunks.eq(self.chunks.iter().copied())
        {
            return Err(COVERAGE);
        }
        Ok(())
    }

    pub(super) fn proofs<'a>(
        &self,
        lookup: &ScopedLookup,
        frames: &[&ScopedFrame],
        tickets: &mut impl Iterator<Item = (usize, &'a (ProofDirection, SessionBinding))>,
        bindings: &mut BTreeSet<Bytes>,
    ) -> Check {
        let (_, actual) = lookup.resolved.as_ref().ok_or(COVERAGE)?;
        let private = matches!(lookup.target.server.scope, ContactScope::Private(_));
        let identified = private || lookup.client.role == ClientRole::Publisher;
        let mut connection = None;
        for (direction, target, kind, frame) in [
            (
                ProofDirection::ClientToServer,
                &lookup.target,
                Kind::ClientProof,
                frames.first(),
            ),
            (
                ProofDirection::ServerToClient,
                actual,
                Kind::ServerProof,
                frames.get(1),
            ),
        ] {
            if direction == ProofDirection::ClientToServer && !identified {
                if !frame.is_some_and(|f| f.kind == kind && f.bytes.is_empty()) {
                    return Err(IDENTITY);
                }
                continue;
            }
            let (index, (side, issued)) = tickets.next().ok_or(COVERAGE)?;
            if *side != direction || issued.target != *target || issued.client != lookup.client {
                return Err(IDENTITY);
            }
            if connection
                .replace(&issued.connection)
                .is_some_and(|c| c != &issued.connection)
            {
                return Err(ISOLATION);
            }
            // A different private listener rejects the caller proof before
            // transmitting its own ticket. Still check the rejected binding.
            if direction == ProofDirection::ServerToClient && private && actual != &lookup.target {
                if frame.is_some() {
                    return Err(PRIVATE);
                }
            } else {
                let frame = frame.ok_or(COVERAGE)?;
                if frame.kind != kind || frame.bytes.as_ref() != (index as u64).to_be_bytes() {
                    return Err(IDENTITY);
                }
            }
        }
        if !bindings.insert(connection.ok_or(COVERAGE)?.clone()) {
            return Err(ISOLATION);
        }
        if frames.len() > 2 || self.dispatched {
            return Err(COVERAGE);
        }
        self.account(frames, false)
    }

    pub(super) fn application(
        &self,
        frames: &[&ScopedFrame],
        attempt: &FaultCallContext,
        window: &Window,
        n: usize,
        counts: &mut Coverage,
    ) -> Check {
        let (request, response) = frames.split_first().ok_or(COVERAGE)?;
        if request.kind != Kind::Request || request.bytes != attempt.payload {
            return Err(COVERAGE);
        }
        let mut dropped = false;
        let stream = matches!(window.activity, Activity::Read(_)) && n == 1;
        if (attempt.kind == CallKind::OpenStream) != stream {
            return Err(ISOLATION);
        }
        let reply = || -> Check<&[u8]> {
            let [frame] = response else {
                return Err(COVERAGE);
            };
            if frame.kind != Kind::Reply {
                return Err(COVERAGE);
            }
            Ok(&frame.bytes)
        };
        match &window.activity {
            Activity::Feed(updates) if self.op == UPDATE => {
                let update = &updates[n];
                dropped = update.dropped;
                counts.retries += usize::from(update.retry);
                counts
                    .checks
                    .require(KEY, request.bytes.as_ref() == [update.cursor])?;
                if let Some((more, notice)) = &update.reply {
                    let (flag, bytes) = reply()?.split_first().ok_or(COVERAGE)?;
                    counts
                        .checks
                        .require(KEY, *flag == u8::from(*more) && bytes == notice.frame)?;
                    if notice.body().subject.scope != window.server.scope {
                        return Err(PRIVATE);
                    }
                    counts.advertisements += 1;
                } else if !response.is_empty() {
                    return Err(COVERAGE);
                }
            }
            Activity::Read(data) if !stream && self.op == OP_GET_OBJECT => {
                if request.bytes != GetObjectRequest::new(data.entry.clone()).encode() {
                    return Err(KEY);
                }
                counts.visible_links += data.verify(&data.entry, reply()?)?;
            }
            Activity::Read(data) if stream && self.op == OP_GET_SHARD_OBJECTS => {
                let request = GetShardObjectsRequest::decode(&request.bytes).map_err(|_| KEY)?;
                if request.shard_id() != &data.shard || request.cids() != data.cids {
                    return Err(ISOLATION);
                }
                let (ack, chunks) = response.split_first().ok_or(COVERAGE)?;
                if ack.kind != Kind::Reply
                    || !ack.bytes.is_empty()
                    || chunks.len() != data.cids.len()
                {
                    return Err(COVERAGE);
                }
                for (chunk, cid) in chunks.iter().zip(&data.cids) {
                    if chunk.kind != Kind::Chunk {
                        return Err(COVERAGE);
                    }
                    let frame = decode_shard_object_stream_frame(
                        &chunk.bytes,
                        ObjectBounds::DRAFT_DEFAULT.max_raw_object_bytes,
                    )
                    .map_err(|_| KEY)?;
                    if frame.cid() != cid {
                        return Err(ISOLATION);
                    }
                    counts.visible_links += data.verify(cid, frame.raw_bytes())?;
                }
            }
            Activity::Publish(data) if self.op == OP_ANNOUNCE_ROOT => {
                if request.bytes != AnnounceRootRequest::new(data.entry.clone()).encode()
                    || reply()? != AnnounceRootResponse::new(true).encode()
                {
                    return Err(KEY);
                }
                counts.advertisements += 1;
            }
            _ => return Err(ISOLATION),
        }
        if self.dispatched == dropped {
            return Err(COVERAGE);
        }
        counts.dropped_requests += usize::from(!self.dispatched);
        counts.replies += usize::from(!response.is_empty());
        self.account(frames, dropped)
    }
}

impl Edition {
    fn verify(&self, cid: &Cid, raw: &[u8]) -> Check<usize> {
        let envelope = verify_and_decode_envelope(
            cid,
            raw,
            &ObjectBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
        .map_err(|_| "invalid object bytes or envelope")?;
        if envelope
            .links()
            .iter()
            .any(|child| !self.cids.contains(child))
        {
            return Err(PRIVATE);
        }
        Ok(envelope.links().len())
    }
}
