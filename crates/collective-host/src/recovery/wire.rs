//! Read-only calls behind the ordinary collection admission gate. Requests
//! use the draft GetObject framing for the record CID, plus a zero-based u8
//! position for a symbol. Neither reply carries any additional framing.

use collective_object::{Cid, FormatPolicy, verify_and_decode_recovery_record};
use collective_storage::LocalStore;
use collective_transport::{Bytes, OperationId, PeerContext, TransportError};

use super::{FRAGMENTS, RECORDS, RecoveryFailure};
use crate::peer::map_local_store_read_error;
use crate::shard_wire::handler::is_shard_quarantined_in_store;
use crate::wire::{
    check_wire_version_for_encode, decode_single_cid_frame, encode_single_cid_frame,
};
use crate::{
    GetManifestPageRequest, GetShardDescriptorRequest, HostPeerHandler,
    MAX_GET_OBJECT_REQUEST_BYTES, encode_get_manifest_page_request_with_policy,
    encode_get_shard_descriptor_request_with_policy,
};

pub const OP_GET_RECOVERY_RECORD: OperationId = OperationId::from_static("v1.recovery.record");
pub const OP_GET_RECOVERY_FRAGMENT: OperationId = OperationId::from_static("v1.recovery.fragment");

#[derive(Clone, Copy)]
pub(super) enum Item {
    Descriptor,
    Page,
    Record,
    Fragment(usize),
}

pub(super) fn request(
    item: Item,
    sources: &super::RecoverySources,
    cid: &Cid,
    policy: FormatPolicy,
) -> Result<Bytes, RecoveryFailure> {
    let body = match item {
        Item::Descriptor => encode_get_shard_descriptor_request_with_policy(
            &GetShardDescriptorRequest::new(sources.shard_id.clone()),
            policy,
        ),
        Item::Page => encode_get_manifest_page_request_with_policy(
            &GetManifestPageRequest::new(cid.clone()),
            policy,
        ),
        Item::Record | Item::Fragment(_) => check_wire_version_for_encode(policy)
            .map(|()| encode_single_cid_frame(&sources.record_cid)),
    }
    .map_err(|_| RecoveryFailure::Transport(TransportError::Rejected))?;
    match item {
        Item::Fragment(i) => {
            let mut raw = body.to_vec();
            raw.push(
                u8::try_from(i)
                    .map_err(|_| collective_object::RecoveryError::InvalidFragmentIndex(i))?,
            );
            Ok(Bytes::from(raw))
        }
        _ => Ok(body),
    }
}

pub(crate) fn decode_request(
    op: &OperationId,
    payload: &[u8],
    policy: FormatPolicy,
) -> Result<(Cid, Option<u8>), TransportError> {
    let (index, payload) = if op == &OP_GET_RECOVERY_FRAGMENT {
        let (&index, rest) = payload.split_last().ok_or(TransportError::Rejected)?;
        (Some(index), rest)
    } else {
        (None, payload)
    };
    let cid = decode_single_cid_frame(
        payload,
        MAX_GET_OBJECT_REQUEST_BYTES,
        "empty recovery request",
        "invalid recovery record CID",
        policy,
    )
    .map_err(|_| TransportError::Rejected)?;
    Ok((cid, index))
}

impl<S: LocalStore + 'static> HostPeerHandler<S> {
    pub(crate) async fn handle_recovery_request(
        &self,
        ctx: &PeerContext,
        op: &OperationId,
        payload: &[u8],
    ) -> Result<Bytes, TransportError> {
        let (ref cid, index) = decode_request(op, payload, self.policy)?;
        let key = cid.as_canonical_bytes();
        let _permit = self.acquire_read_gate(ctx.cancel()).await?;
        let store = self.store.as_ref();
        if !store
            .is_metadata_durable(&RECORDS, key)
            .await
            .map_err(map_local_store_read_error)?
        {
            return Err(TransportError::NotFound);
        }
        let raw = store
            .get_metadata(&RECORDS, key)
            .await
            .map_err(map_local_store_read_error)?
            .ok_or(TransportError::NotFound)?;
        let record = verify_and_decode_recovery_record(cid, &raw, self.policy)
            .map_err(|_| TransportError::NotFound)?;
        if is_shard_quarantined_in_store(store, record.shard_id(), self.shard_state.as_deref())
            .await
            .map_err(map_local_store_read_error)?
        {
            return Err(TransportError::NotFound);
        }
        if ctx.is_cancelled() {
            return Err(TransportError::Cancelled);
        }
        let Some(index) = index.map(usize::from) else {
            return Ok(Bytes::from_owner(raw));
        };
        let key = record
            .fragment_cids()
            .get(index)
            .ok_or(TransportError::Rejected)?
            .as_canonical_bytes();
        if store
            .is_metadata_durable(&FRAGMENTS, key)
            .await
            .map_err(map_local_store_read_error)?
        {
            let bytes = store
                .get_metadata(&FRAGMENTS, key)
                .await
                .map_err(map_local_store_read_error)?
                .ok_or(TransportError::NotFound)?;
            record
                .verify_fragment(index, &bytes, self.policy)
                .map_err(|_| TransportError::NotFound)?;
            return Ok(Bytes::from_owner(bytes));
        }

        let encoded = self
            .encode_local_locked(record.shard_id(), record.k(), record.m(), ctx.cancel())
            .await
            .map_err(|e| match e {
                RecoveryFailure::Store(err) => map_local_store_read_error(err),
                _ if ctx.is_cancelled() => TransportError::Cancelled,
                _ => TransportError::NotFound,
            })?;
        if encoded.record_cid() != cid {
            return Err(TransportError::NotFound);
        }
        Ok(Bytes::copy_from_slice(
            encoded
                .fragments()
                .nth(index)
                .ok_or(TransportError::NotFound)?,
        ))
    }
}
