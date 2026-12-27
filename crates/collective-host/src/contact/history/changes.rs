//! Only the contact purpose carries endpoints. A rotation has one body,
//! not a pair of independently substitutable owner statements.

use collective_transport::{
    Bytes, ContactBody, ContactError, ContactPurpose, ContactRecord, ContactRevision,
    ContactTimeNs, ContactUpdate, Freshness, ScopedPeer,
};

use super::{ContactHistory, HistoryError, Identity, KeyStatus, Owner};

#[derive(Clone, PartialEq, Eq)]
pub struct Transition {
    /// Purpose `Rotation`, no endpoints, next revision of the old key.
    pub predecessor: ContactBody,
    pub successor: ScopedPeer,
    pub successor_key: Bytes,
}

pub enum SignedUpdate {
    /// Contact or final withdrawal.
    Owner { body: ContactBody, signature: Bytes },
    Rotation {
        transition: Transition,
        old_signature: Bytes,
        new_signature: Bytes,
    },
}

impl SignedUpdate {
    fn body(&self) -> &ContactBody {
        match self {
            Self::Owner { body, .. } => body,
            Self::Rotation { transition, .. } => &transition.predecessor,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Decision {
    Contact(ContactUpdate),
    Rotated,
    Withdrawn,
}

impl ContactHistory<'_> {
    /// Select `expected` locally, not from the message or its forwarder.
    /// A missing or expired rotation requires independent introduction.
    /// A valid competing successor also suspends the previously followed
    /// lineage before returning [`HistoryError::ConfirmationRequired`].
    pub async fn receive(
        &mut self,
        expected: &ScopedPeer,
        update: &SignedUpdate,
        time: Freshness,
    ) -> Result<Decision, HistoryError> {
        self.decide(time, |book, now| {
            book.apply(expected, Owner::Remote, update, now)
        })
        .await
    }

    /// Hand a locally prepared statement to the emitter only after committing
    /// its exact revision and body ID. The emitter runs outside the write gate.
    /// A stopped issuer may still send a final withdrawal, not advertise.
    pub async fn issue(
        &mut self,
        issuer: &ScopedPeer,
        update: SignedUpdate,
        time: Freshness,
        emit: impl FnOnce(SignedUpdate),
    ) -> Result<Decision, HistoryError> {
        let decision = self
            .decide(time, |book, now| {
                book.apply(issuer, Owner::Local, &update, now)
            })
            .await?;
        if matches!(decision, Decision::Contact(_)) && !self.consent(issuer) {
            return Err(HistoryError::NoConsent);
        }
        emit(update);
        Ok(decision)
    }

    fn consent(&self, peer: &ScopedPeer) -> bool {
        self.serving
            .as_ref()
            .is_some_and(|(id, token)| id == &peer.peer_id && !token.is_cancelled())
    }

    fn apply(
        &mut self,
        peer: &ScopedPeer,
        owner: Owner,
        update: &SignedUpdate,
        now: ContactTimeNs,
    ) -> Result<Decision, HistoryError> {
        let body = update.body();
        let known = self.identity(peer)?;
        if body.subject != *peer || known.owner != owner {
            return Err(ContactError::WrongSubject.into());
        }
        if body.verification_key != known.verification_key {
            return Err(ContactError::InactiveKey.into());
        }
        // The sole use of a rotated key is to detect conflicting evidence
        // at its final revision. It can never install a route or successor.
        let rival = owner == Owner::Remote
            && matches!(known.status, KeyStatus::Rotated { .. })
            && known
                .record
                .as_ref()
                .is_some_and(|r| r.accepted.revision == body.revision);
        if rival {
            // For a rival, the stored binding is authoritative: the old key
            // is already retired. Its signature can suspend, never grant, trust.
            let record = match update {
                SignedUpdate::Owner { signature, .. }
                    if body.purpose == ContactPurpose::Contact =>
                {
                    self.routes
                        .verify_for_conflict(peer, body, signature, now)?
                }
                _ => self.verify_final(update, now)?,
            };
            return self.check_rival(peer, update, record.accepted);
        }
        self.active(peer, owner)?;
        if owner == Owner::Local {
            if body.purpose != ContactPurpose::Withdrawal && !self.consent(peer) {
                return Err(HistoryError::NoConsent);
            }
            let last = known.record.as_ref().map_or(0, |r| r.accepted.revision);
            if last.checked_add(1) != Some(body.revision) {
                return Err(HistoryError::NotNext);
            }
        }
        if body.issued_at < known.since {
            return Err(ContactError::FreshEvidenceRequired.into());
        }
        if let SignedUpdate::Owner { signature, .. } = update
            && body.purpose == ContactPurpose::Contact
        {
            if body.endpoints.len() > self.limits.contact.max_endpoints {
                return Err(ContactError::InvalidBounds.into());
            }
            if known.status == KeyStatus::AwaitingContact
                && known
                    .record
                    .as_ref()
                    .is_some_and(|r| body.revision <= r.accepted.revision)
            {
                return Err(ContactError::FreshEvidenceRequired.into());
            }
            let change =
                self.routes
                    .update(peer, body.clone(), signature, Freshness::Trusted(now))?;
            let known = self.identities.get_mut(&peer.peer_id).unwrap();
            known.record = self.routes.record(peer).cloned();
            known.status = KeyStatus::Active;
            if change != ContactUpdate::Unchanged {
                self.cancel_generation(&peer.peer_id);
            }
            if owner == Owner::Local {
                self.routes.evict_addresses(peer);
            }
            return Ok(Decision::Contact(change));
        }

        if !self.verifier.active_key(peer, &body.verification_key) {
            return Err(ContactError::InactiveKey.into());
        }
        let record = self.verify_final(update, now)?;
        // Pre-interruption evidence can still prove a same-revision conflict,
        // even across statement purposes, before checking `fresh_from`.
        if known
            .record
            .as_ref()
            .is_some_and(|r| r.accepted.revision == body.revision)
        {
            return match self.routes.record_conflict(peer, record.accepted) {
                Ok(ContactUpdate::Frozen { .. }) | Err(ContactError::Frozen) => {
                    self.identities.get_mut(&peer.peer_id).unwrap().record =
                        self.routes.record(peer).cloned();
                    self.invalidate(peer);
                    Err(ContactError::Frozen.into())
                }
                Ok(_) => Err(ContactError::InvalidSignature.into()),
                Err(error) => Err(error.into()),
            };
        }
        if body.issued_at < self.routes.clock().fresh_from {
            return Err(ContactError::FreshEvidenceRequired.into());
        }
        if known
            .record
            .as_ref()
            .is_some_and(|r| r.conflicting.is_some())
        {
            return Err(HistoryError::ConfirmationRequired);
        }
        let (status, decision) = match update {
            SignedUpdate::Owner { .. } => {
                if known
                    .record
                    .as_ref()
                    .is_some_and(|r| body.revision < r.accepted.revision)
                {
                    return Err(ContactError::OlderRevision.into());
                }
                (KeyStatus::Withdrawn, Ok(Decision::Withdrawn))
            }
            SignedUpdate::Rotation { transition, .. } => {
                if known.status != KeyStatus::Active
                    || known
                        .record
                        .as_ref()
                        .and_then(|r| r.accepted.revision.checked_add(1))
                        != Some(body.revision)
                    || self
                        .competing_proof(&transition.successor.peer_id)
                        .is_some()
                {
                    return Err(HistoryError::ConfirmationRequired);
                }
                let next = &transition.successor;
                let installed = self.insert(
                    next,
                    Identity {
                        owner,
                        verification_key: transition.successor_key.clone(),
                        status: KeyStatus::AwaitingContact,
                        record: None,
                        lineage: known.lineage.clone(),
                        last_service: known.last_service,
                        since: body.issued_at,
                    },
                );
                // A full table cannot admit a successor, but the verified
                // final revision must still stop the old key.
                let decision = match installed {
                    Ok(()) => Ok(Decision::Rotated),
                    Err(HistoryError::Full) => Err(HistoryError::Full),
                    Err(error) => return Err(error),
                };
                (
                    KeyStatus::Rotated {
                        successor: next.peer_id.clone(),
                        competing: None,
                    },
                    decision,
                )
            }
        };
        let previous = self.identities.get_mut(&peer.peer_id).unwrap();
        previous.record = Some(record);
        previous.status = status;
        previous.last_service = None;
        self.invalidate(peer);
        decision
    }

    fn verify_final(
        &self,
        update: &SignedUpdate,
        now: ContactTimeNs,
    ) -> Result<ContactRecord, HistoryError> {
        let body = update.body();
        if !body.endpoints.is_empty() {
            return Err(ContactError::InvalidBounds.into());
        }
        let limits = self.limits.contact;
        let valid_until = match limits.deadline(body, now) {
            Err(ContactError::Expired) if body.purpose == ContactPurpose::Rotation => {
                return Err(HistoryError::ConfirmationRequired);
            }
            result => result?,
        };
        let name = body.subject.peer_id.as_bytes();
        let key = body.verification_key.as_ref();
        let body_id = match update {
            SignedUpdate::Owner { signature, .. } if body.purpose == ContactPurpose::Withdrawal => {
                limits.check_fields([name, key, signature])?;
                self.verifier
                    .verify_owner(body, signature)
                    .ok_or(ContactError::InvalidSignature)?
            }
            SignedUpdate::Rotation {
                transition,
                old_signature,
                new_signature,
            } if body.purpose == ContactPurpose::Rotation => {
                let next = &transition.successor;
                self.check_scope(next)?;
                if *next == body.subject || transition.successor_key == body.verification_key {
                    return Err(ContactError::WrongSubject.into());
                }
                limits.check_fields([
                    name,
                    key,
                    next.peer_id.as_bytes(),
                    &transition.successor_key,
                    old_signature,
                    new_signature,
                ])?;
                if !self.verifier.active_key(next, &transition.successor_key) {
                    return Err(ContactError::InactiveKey.into());
                }
                let verify = |key: &[u8], signature: &[u8]| {
                    self.verifier
                        .verify_transition(transition, key, signature)
                        .ok_or(ContactError::InvalidSignature)
                };
                let old = verify(&body.verification_key, old_signature)?;
                if old != verify(&transition.successor_key, new_signature)? {
                    return Err(ContactError::InvalidSignature.into());
                }
                old
            }
            _ => return Err(ContactError::WrongPurpose.into()),
        };
        if body_id.is_empty() || body_id.len() > limits.max_bytes {
            return Err(ContactError::InvalidBounds.into());
        }
        Ok(ContactRecord {
            accepted: ContactRevision {
                revision: body.revision,
                body_id,
            },
            valid_until,
            conflicting: None,
        })
    }

    fn check_rival(
        &mut self,
        peer: &ScopedPeer,
        update: &SignedUpdate,
        candidate: ContactRevision,
    ) -> Result<Decision, HistoryError> {
        let old = self.identities.get_mut(&peer.peer_id).unwrap();
        let record = old.record.as_mut().unwrap();
        if record.accepted == candidate {
            return Err(HistoryError::Retired);
        }
        if record.conflicting.is_some() {
            return Err(HistoryError::ConfirmationRequired);
        }
        let KeyStatus::Rotated { competing, .. } = &mut old.status else {
            return Err(HistoryError::Retired);
        };
        if let SignedUpdate::Rotation { transition, .. } = update {
            *competing = Some(transition.successor.peer_id.clone());
        }
        record.conflicting = Some(candidate);
        let lineage = old.lineage.clone();
        // A late proof can arrive after another rotation. Suspend the live
        // tip, not just the immediate successor, without reviving any ancestor.
        if let Some((id, tip)) = self.identities.iter_mut().find(|(_, entry)| {
            entry.lineage == lineage
                && matches!(entry.status, KeyStatus::Active | KeyStatus::AwaitingContact)
        }) {
            tip.status = KeyStatus::Disputed {
                predecessor: peer.peer_id.clone(),
            };
            tip.last_service = None;
            let disputed = ScopedPeer {
                peer_id: id.clone(),
                ..peer.clone()
            };
            self.invalidate(&disputed);
        }
        Err(HistoryError::ConfirmationRequired)
    }
}
