//! Private to this simulation. Both frames start with the draft version and
//! a one-byte count. The request contains self-delimiting bare CIDs. A reply
//! repeats each CID, a status and, for a hit, a big-endian u32 length and
//! the original unverified bytes. Order is not a correlation mechanism.

use std::collections::BTreeMap;
use std::sync::Arc;

use collective_host::{
    GetObjectRequest, MAX_GET_OBJECT_REQUEST_BYTES, OP_GET_OBJECT,
    PEER_WIRE_VERSION_DRAFT_V1 as VERSION,
};
use collective_object::Cid;
use collective_runtime::BoxFuture;
use collective_transport::{
    BoxChunkStream, Bytes, OperationId, PeerContext, PeerHandler, TransportError,
};

use super::super::{Fault, ObjectFault};
use super::{MAX_WIDTH, RAW_LIMIT};
use crate::config::sha256_hex;

pub const GET_MANY: OperationId = OperationId::from_static("experiment.objects.get");
pub const REQUEST_LIMIT: usize = MAX_GET_OBJECT_REQUEST_BYTES;
pub const RESPONSE_LIMIT: usize = RAW_LIMIT;
const HEADER: usize = 2;
const MISSING: u8 = 0;
const FOUND: u8 = 1;
const DEFERRED: u8 = 2;

pub fn fits(group: &[&Cid], next: &Cid) -> bool {
    group.len() < MAX_WIDTH
        && HEADER
            + group
                .iter()
                .map(|cid| cid.as_canonical_bytes().len())
                .sum::<usize>()
            + next.as_canonical_bytes().len()
            <= REQUEST_LIMIT
}

pub fn request(cids: &[Cid]) -> Result<Bytes, TransportError> {
    if !(2..=MAX_WIDTH).contains(&cids.len()) {
        return Err(TransportError::Rejected);
    }
    let mut frame = vec![VERSION, cids.len() as u8];
    for (i, cid) in cids.iter().enumerate() {
        let bytes = cid.as_canonical_bytes();
        if frame.len() + bytes.len() > REQUEST_LIMIT || cids[..i].contains(cid) {
            return Err(TransportError::Rejected);
        }
        frame.extend_from_slice(bytes);
    }
    Ok(frame.into())
}

pub fn requested(op: &OperationId, payload: &[u8]) -> Result<Vec<Cid>, TransportError> {
    if op == &OP_GET_OBJECT {
        return GetObjectRequest::decode(payload)
            .map(|get| vec![get.into_cid()])
            .map_err(|_| TransportError::Rejected);
    }
    let Some((&[VERSION, count], mut rest)) = payload.split_first_chunk::<HEADER>() else {
        return Err(TransportError::Rejected);
    };
    if op != &GET_MANY
        || payload.len() > REQUEST_LIMIT
        || !(2..=MAX_WIDTH).contains(&usize::from(count))
    {
        return Err(TransportError::Rejected);
    }
    let mut cids = Vec::new();
    for _ in 0..count {
        let (cid, tail) = Cid::decode_prefix(rest).map_err(|_| TransportError::Rejected)?;
        if cids.contains(&cid) {
            return Err(TransportError::Rejected);
        }
        cids.push(cid);
        rest = tail;
    }
    if !rest.is_empty() {
        return Err(TransportError::Rejected);
    }
    Ok(cids)
}

/// Delegate every item to the ordinary blind handler under the same context.
/// The simulator's source label selects a fault, never permission to read.
pub struct Publisher {
    pub host: Arc<dyn PeerHandler>,
    pub fault: Option<Arc<ObjectFault>>,
}

impl PeerHandler for Publisher {
    fn handle_request<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        if op != GET_MANY {
            return self.host.handle_request(ctx, op, payload);
        }
        Box::pin(async move {
            let cids = requested(&op, &payload)?;
            // Reserve every CID and status first. A page that cannot fit with
            // its framing can still be fetched by an ordinary bounded get.
            let mut remaining = RESPONSE_LIMIT - payload.len() - cids.len();
            let mut frame = vec![VERSION, cids.len() as u8];
            for cid in cids {
                if ctx.is_cancelled() {
                    return Err(TransportError::Cancelled);
                }
                let fault = self
                    .fault
                    .as_ref()
                    .filter(|f| f.cid == cid && ctx.source() == Some(&f.reader.to_peer_id()))
                    .map(|f| f.fault);
                frame.extend_from_slice(cid.as_canonical_bytes());
                let get = GetObjectRequest::new(cid).encode();
                let raw = match self.host.handle_request(ctx, OP_GET_OBJECT, get).await {
                    Ok(_) if fault == Some(Fault::Missing) => None,
                    Ok(raw) => Some(raw),
                    Err(TransportError::NotFound) => None,
                    Err(e) => return Err(e),
                };
                let Some(raw) = raw else {
                    frame.push(MISSING);
                    continue;
                };
                if raw.is_empty() || raw.len() > RAW_LIMIT {
                    return Err(TransportError::MalformedResponse);
                }
                if raw.len() + 4 > remaining {
                    frame.push(DEFERRED);
                    continue;
                }
                remaining -= raw.len() + 4;
                frame.push(FOUND);
                frame.extend_from_slice(&(raw.len() as u32).to_be_bytes());
                let start = frame.len();
                frame.extend_from_slice(&raw);
                if fault == Some(Fault::Corrupt) {
                    frame[start] ^= 1;
                }
            }
            Ok(frame.into())
        })
    }

    fn handle_stream<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        self.host.handle_stream(ctx, op, payload)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Item {
    Raw(usize),
    Missing,
    Deferred,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Receipt {
    pub sha256: String,
    pub encoded_bytes: usize,
    pub items: Vec<(Cid, Item)>,
}

pub type Reply = Result<Bytes, TransportError>;

/// Validate the entire frame before releasing any slice to its original
/// GetObject future. PeerClient must still verify each CID before parsing.
pub fn decode(
    cids: &[Cid],
    frame: Bytes,
) -> Result<(Receipt, BTreeMap<Cid, Reply>), TransportError> {
    use TransportError::MalformedResponse as Invalid;

    let Some((&[VERSION, count], mut rest)) = frame.split_first_chunk::<HEADER>() else {
        return Err(Invalid);
    };
    if frame.len() > RESPONSE_LIMIT
        || usize::from(count) != cids.len()
        || !(2..=MAX_WIDTH).contains(&cids.len())
    {
        return Err(Invalid);
    }
    let mut replies = BTreeMap::new();
    let mut items = Vec::new();
    for _ in cids {
        let (cid, tail) = Cid::decode_prefix(rest).map_err(|_| Invalid)?;
        if !cids.contains(&cid) || replies.contains_key(&cid) {
            return Err(Invalid);
        }
        let (&tag, tail) = tail.split_first().ok_or(Invalid)?;
        rest = tail;
        let (item, reply) = match tag {
            MISSING => (Item::Missing, Err(TransportError::NotFound)),
            DEFERRED => (Item::Deferred, Err(TransportError::Overloaded)),
            FOUND => {
                let (size, tail) = rest.split_first_chunk::<4>().ok_or(Invalid)?;
                let len = u32::from_be_bytes(*size) as usize;
                if !(1..=RAW_LIMIT).contains(&len) {
                    return Err(Invalid);
                }
                let (raw, tail) = tail.split_at_checked(len).ok_or(Invalid)?;
                rest = tail;
                (Item::Raw(len), Ok(frame.slice_ref(raw)))
            }
            _ => return Err(Invalid),
        };
        replies.insert(cid.clone(), reply);
        items.push((cid, item));
    }
    if !rest.is_empty() {
        return Err(Invalid);
    }
    Ok((
        Receipt {
            sha256: sha256_hex(&frame),
            encoded_bytes: frame.len(),
            items,
        },
        replies,
    ))
}
