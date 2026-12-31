//! Durable visible-link checks shared by local reconciliation and `HasObject`.

use std::collections::{BTreeSet, VecDeque};

#[cfg(doc)]
use collective_object::ObjectEnvelope;
use collective_object::{Cid, FormatPolicy, ObjectBounds, ObjectError, verify_and_decode_envelope};
use collective_runtime::CancellationToken;
use collective_storage::{CompletenessStatus, LocalStore, LocalStoreError};

use crate::peer::validate_cid_verifiable;
use crate::wire::HasObjectResponse;

pub(crate) enum CompletenessCheckError {
    LocalStore(LocalStoreError),
    Cancelled,
}

/// Evaluate whether `store` holds a verified, **crash-durable (flushed)**
/// complete copy of the Merkle DAG rooted at bare `root`, walking strictly
/// visible [`ObjectEnvelope::links`] without decryption keys (ADR 0003,
/// ADR 0005, ADR 0009).
///
/// Uses authoritative per-CID [`LocalStore::is_object_durable`] checks so
/// volatile/unflushed writes (including direct writes or standalone handlers
/// in a mixed durable/volatile store), missing objects, locally corrupted
/// objects, or unverifiable child CIDs never claim
/// [`CompletenessStatus::CompleteCopy`].
///
/// Any intact durable object with [`ObjectError::UnknownEnvelopeVersion`]
/// yields [`CompletenessStatus::UnknownChildren`] — never assumed to have zero
/// links.
pub(crate) async fn evaluate_durable_completeness<S: LocalStore + ?Sized>(
    store: &S,
    root: &Cid,
    bounds: &ObjectBounds,
    policy: FormatPolicy,
    cancel: Option<&CancellationToken>,
) -> Result<CompletenessStatus, CompletenessCheckError> {
    if cancel.is_some_and(CancellationToken::is_cancelled) {
        return Err(CompletenessCheckError::Cancelled);
    }

    let mut queue = VecDeque::new();
    let mut visited = BTreeSet::new();
    let mut missing = BTreeSet::new();
    let mut first_unknown: Option<Cid> = None;

    visited.insert(root.clone());
    queue.push_back(root.clone());

    while let Some(cid) = queue.pop_front() {
        if cancel.is_some_and(CancellationToken::is_cancelled) {
            return Err(CompletenessCheckError::Cancelled);
        }

        if validate_cid_verifiable(&cid, policy).is_err() {
            missing.insert(cid);
            continue;
        }

        match store.is_object_durable(&cid).await {
            Ok(true) => {}
            Ok(false)
            | Err(LocalStoreError::UnavailableLocally | LocalStoreError::CorruptLocalData(_)) => {
                missing.insert(cid);
                continue;
            }
            Err(err) => return Err(CompletenessCheckError::LocalStore(err)),
        }

        match store.get_object(&cid).await {
            Ok(raw_bytes) => match verify_and_decode_envelope(&cid, &raw_bytes, bounds, policy) {
                Ok(envelope) => {
                    for child in envelope.links() {
                        if visited.insert(child.clone()) {
                            queue.push_back(child.clone());
                        }
                    }
                }
                Err(ObjectError::UnknownEnvelopeVersion { .. }) => {
                    if first_unknown.is_none() {
                        first_unknown = Some(cid);
                    }
                }
                Err(_) => {
                    missing.insert(cid);
                }
            },
            Err(LocalStoreError::UnavailableLocally | LocalStoreError::CorruptLocalData(_)) => {
                missing.insert(cid);
            }
            Err(err) => return Err(CompletenessCheckError::LocalStore(err)),
        }
    }

    if let Some(at) = first_unknown {
        Ok(CompletenessStatus::UnknownChildren { at })
    } else if !missing.is_empty() {
        Ok(CompletenessStatus::Incomplete {
            missing: missing.into_iter().collect(),
        })
    } else {
        Ok(CompletenessStatus::CompleteCopy)
    }
}

/// Evaluate durable presence and complete-copy status for a single queried
/// bare `cid` in response to `OP_HAS_OBJECT` using authoritative per-CID
/// [`LocalStore::is_object_durable`] checks (ADR 0003, ADR 0005).
pub(crate) async fn evaluate_has_object_durable<S: LocalStore + ?Sized>(
    store: &S,
    cid: &Cid,
    bounds: &ObjectBounds,
    policy: FormatPolicy,
    cancel: &CancellationToken,
) -> Result<HasObjectResponse, CompletenessCheckError> {
    if cancel.is_cancelled() {
        return Err(CompletenessCheckError::Cancelled);
    }

    match store.is_object_durable(cid).await {
        Ok(true) => {}
        Ok(false)
        | Err(LocalStoreError::UnavailableLocally | LocalStoreError::CorruptLocalData(_)) => {
            return Ok(HasObjectResponse::absent());
        }
        Err(err) => return Err(CompletenessCheckError::LocalStore(err)),
    }

    if cancel.is_cancelled() {
        return Err(CompletenessCheckError::Cancelled);
    }

    let raw_bytes = match store.get_object(cid).await {
        Ok(bytes) => bytes,
        Err(LocalStoreError::UnavailableLocally | LocalStoreError::CorruptLocalData(_)) => {
            return Ok(HasObjectResponse::absent());
        }
        Err(err) => return Err(CompletenessCheckError::LocalStore(err)),
    };

    if cancel.is_cancelled() {
        return Err(CompletenessCheckError::Cancelled);
    }

    // Object itself is durably present and verified. Fast-path leaf objects
    // without starting a full BFS, and refuse to claim complete_copy on
    // unfamiliar or invalid envelopes (ADR 0003).
    let envelope = match verify_and_decode_envelope(cid, &raw_bytes, bounds, policy) {
        Ok(env) => env,
        Err(_) => return Ok(HasObjectResponse::present_partial()),
    };

    if envelope.links().is_empty() {
        return Ok(HasObjectResponse::present_complete());
    }

    let status = evaluate_durable_completeness(store, cid, bounds, policy, Some(cancel)).await?;

    if status.is_complete_copy() {
        Ok(HasObjectResponse::present_complete())
    } else {
        Ok(HasObjectResponse::present_partial())
    }
}
