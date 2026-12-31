//! Finite, simulation-only grants. A parent mention alone is not permission
//! to read anything. No listing, discovery, redirects or implicit proof scope.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use collective_host::{GetObjectRequest, OP_GET_OBJECT};
use collective_object::{Cid, HeadHash};
use collective_runtime::BoxFuture;
use collective_sim::{FaultCallContext, FaultDecision, HostId, NetworkFaultHook, SimFaultAction};
use collective_transport::{
    BoxChunkStream, Bytes, CallKind, OperationId, PeerContext, PeerHandler, TransportError,
    TransportKind,
};

use super::{Error, Fault, Json, MAX_CALLS};
use crate::filesystem::corpus::graph::Objects;

pub(super) const TIPS: OperationId = OperationId::from_static("experiment.catch-up.tips");
pub(super) const CERT: OperationId = OperationId::from_static("experiment.catch-up.endorsement");
pub(super) const PROOF: OperationId = OperationId::from_static("experiment.catch-up.predecessor");

#[derive(PartialEq)]
pub(super) struct Grant {
    pub id: Vec<u8>,
    pub summary: Bytes,
    pub certificate: Bytes,
    pub proofs: BTreeMap<Vec<u8>, Bytes>,
    pub missing_proof: Option<HeadHash>,
    pub objects: Objects,
    pub withheld: BTreeSet<Cid>,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Call {
    Summary,
    Certificate,
    Proof(HeadHash),
    Object(Cid),
}

impl Call {
    pub fn json(&self) -> Json {
        Json::string(match self {
            Self::Summary => "summary".into(),
            Self::Certificate => "endorsement".into(),
            Self::Proof(hash) => format!("proof:{}", hash.to_hex()),
            Self::Object(cid) => cid.to_text(),
        })
    }
}

impl Grant {
    fn authorize(&self, op: &OperationId, payload: &[u8]) -> Option<Call> {
        if *op == TIPS && payload == self.id {
            Some(Call::Summary)
        } else if *op == CERT && payload == self.id {
            Some(Call::Certificate)
        } else if *op == PROOF && self.proofs.contains_key(payload) {
            Some(Call::Proof(HeadHash::from_canonical_bytes(payload).ok()?))
        } else if *op == OP_GET_OBJECT {
            let request = GetObjectRequest::decode(payload).ok()?;
            (request.encode() == payload && self.objects.contains_key(request.cid()))
                .then(|| Call::Object(request.into_cid()))
        } else {
            None
        }
    }
}

pub(super) struct Share {
    pub grant: Arc<Grant>,
    pub inner: Arc<dyn PeerHandler>,
}

impl PeerHandler for Share {
    fn handle_request<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        Box::pin(async move {
            let g = &self.grant;
            match g.authorize(&op, &payload).ok_or(TransportError::Rejected)? {
                Call::Summary => Ok(g.summary.clone()),
                Call::Certificate => Ok(g.certificate.clone()),
                Call::Proof(hash) if Some(&hash) == g.missing_proof.as_ref() => {
                    Err(TransportError::NotFound)
                }
                Call::Proof(hash) => Ok(g.proofs[hash.as_canonical_bytes()].clone()),
                Call::Object(cid) => {
                    if g.withheld.contains(&cid) {
                        return Err(TransportError::NotFound);
                    }
                    let bytes = self.inner.handle_request(ctx, op, payload).await?;
                    if bytes.as_ref() != g.objects[&cid].as_ref() {
                        return Err(TransportError::Rejected);
                    }
                    Ok(bytes)
                }
            }
        })
    }

    fn handle_stream<'a>(
        &'a self,
        _: &'a PeerContext,
        _: OperationId,
        _: Bytes,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        Box::pin(async { Err(TransportError::Rejected) })
    }
}

pub(super) struct Script {
    pub from: HostId,
    pub to: HostId,
    pub transport: TransportKind,
    pub grant: Arc<Grant>,
    pub root: Cid,
    pub fault: Fault,
    pub calls: Mutex<Vec<Call>>,
}

impl NetworkFaultHook for Script {
    fn on_call(&self, request: &FaultCallContext) -> FaultDecision {
        let reject = FaultDecision::Inject(SimFaultAction::Fail(TransportError::Rejected));
        if request.from_host != self.from
            || request.to_host != self.to
            || request.kind != CallKind::Request
            || request.transport != self.transport
        {
            return reject;
        }
        let Some(call) = self.grant.authorize(&request.op, &request.payload) else {
            return reject;
        };
        let mut calls = self.calls.lock().expect("catch-up call log poisoned");
        if calls.len() >= MAX_CALLS {
            return reject;
        }
        let first_root =
            matches!(&call, Call::Object(cid) if cid == &self.root) && !calls.contains(&call);
        calls.push(call);
        match (first_root, self.fault) {
            (true, Fault::Corrupt) => FaultDecision::Inject(SimFaultAction::bit_flip(0, 1)),
            (true, Fault::Retry) => FaultDecision::Inject(SimFaultAction::SilentDrop),
            _ => FaultDecision::PassThrough,
        }
    }
}

impl Script {
    pub fn finish(&self, requests: u64) -> Result<Vec<Call>, Error> {
        let calls = std::mem::take(&mut *self.calls.lock().expect("catch-up call log poisoned"));
        if requests != calls.len() as u64 {
            return Err("unmatched, redirected, over-budget or unauthorized request".into());
        }
        Ok(calls)
    }
}
