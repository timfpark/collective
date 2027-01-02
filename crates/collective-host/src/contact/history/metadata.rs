//! One bounded local row per (pool, role). Retiring a predecessor and
//! installing its successor cannot be separated by a flush or a crash.

use std::collections::BTreeMap;
use std::sync::Arc;

use collective_object::{Cid, decode_uvarint, encode_uvarint};
use collective_storage::{LocalStoreError, MetadataNamespace, metadata_entry_bytes};
use collective_transport::{
    Bytes, ContactClock, ContactError, ContactRecord, ContactRevision, ContactRoutes, ContactScope,
    ContactTimeNs, PeerId, RoutingPolicy, ScopedPeer, ServingRole,
};

use crate::{Host, PublishError, host::MetadataMutation};

use super::{
    ContactHistory, HistoryError, HistoryLimits, Identity, IdentityVerifier, KeyLoss, KeyStatus,
    Owner,
};

pub const CONTACT_HISTORY: MetadataNamespace =
    MetadataNamespace::from_static("peer.contact_history");

/// An independent high-water mark for test-store restarts. Keep it outside
/// the backup being checked. The digest covers the whole scoped row; it is
/// never stored as an edition object, exported or used as a peer identity.
pub struct Checkpoint(Cid);

/// A backup cannot attest to its own freshness. Use `New` only for a known
/// first use, not when the checkpoint was lost. An uncertain issuer needs a
/// new key and an independent introduction, not a reset of its old counter.
pub enum Recovery {
    New,
    Current(Checkpoint),
    Uncertain,
}

fn row_key(scope: ContactScope, role: ServingRole) -> Vec<u8> {
    let mut key = match scope {
        ContactScope::PublicDirect => vec![0],
        ContactScope::PublicTorOnly => vec![1],
        ContactScope::Private(pool) => {
            let mut bytes = vec![2];
            encode_uvarint(pool, &mut bytes);
            bytes
        }
    };
    key.push(match role {
        ServingRole::Server => 0,
        ServingRole::BlindHelper => 1,
    });
    key
}

async fn current_locked(
    host: &Host,
    key: &[u8],
    recovery: &Recovery,
) -> Result<Option<Arc<[u8]>>, HistoryError> {
    let value = host.store.get_metadata(&CONTACT_HISTORY, key).await?;
    match (recovery, &value) {
        (Recovery::New, None) => Ok(None),
        (Recovery::Current(Checkpoint(expected)), Some(bytes))
            if host
                .store
                .is_metadata_durable(&CONTACT_HISTORY, key)
                .await?
                && Cid::from_draft_sha256(bytes) == *expected =>
        {
            Ok(value)
        }
        _ => Err(HistoryError::RecoveryRequired),
    }
}

impl Host {
    /// Open one isolated serving history. Supply the same independent
    /// recovery witness across simulated crashes, but fresh time on every
    /// operation. No addresses, sessions or serving permissions are restored.
    pub async fn contact_history<'a>(
        &'a self,
        scope: ContactScope,
        role: ServingRole,
        limits: HistoryLimits,
        verifier: Arc<dyn IdentityVerifier>,
        recovery: &'a mut Recovery,
    ) -> Result<ContactHistory<'a>, HistoryError> {
        if role == ServingRole::BlindHelper && !matches!(scope, ContactScope::Private(_)) {
            return Err(ContactError::WrongSubject.into());
        }
        let policy = match scope {
            ContactScope::PublicDirect => RoutingPolicy::direct_only(),
            ContactScope::PublicTorOnly | ContactScope::Private(_) => RoutingPolicy::tor_only(),
        };
        let key = row_key(scope, role);
        let _permit = self.acquire_storage_write_permit().await?;
        let (clock, identities) = match current_locked(self, &key, recovery).await? {
            None => (ContactClock::default(), BTreeMap::new()),
            Some(bytes) => decode(&bytes, &key, limits)?,
        };
        let mut records = BTreeMap::new();
        for (id, identity) in &identities {
            if matches!(
                identity.status,
                KeyStatus::Active | KeyStatus::AwaitingContact | KeyStatus::Disputed { .. }
            ) && let Some(record) = &identity.record
            {
                let peer = ScopedPeer {
                    scope,
                    role,
                    peer_id: id.clone(),
                };
                records.insert(peer, (identity.verification_key.clone(), record.clone()));
            }
        }
        let closed = self.cancellation_token().child_token();
        Ok(ContactHistory {
            host: self,
            recovery,
            scope,
            role,
            limits,
            routes: ContactRoutes::from_history(
                policy,
                limits.contact,
                verifier.clone(),
                clock,
                records,
            )
            .with_lifetime(closed.clone()),
            verifier,
            identities,
            serving: None,
            closed,
        })
    }
}

impl ContactHistory<'_> {
    pub(super) async fn commit(&mut self) -> Result<(), HistoryError> {
        // Even dropping the future mid-write must leave no usable session,
        // consent or apparently current checkpoint.
        let guard = self.closed.drop_guard();
        let previous = std::mem::replace(self.recovery, Recovery::Uncertain);
        let _permit = self.host.acquire_storage_write_permit().await?;
        let key = row_key(self.scope, self.role);
        let old = current_locked(self.host, &key, &previous).await?;
        let value = encode(&key, self.routes.clock(), &self.identities);
        if old.as_deref() == Some(&value) {
            *self.recovery = previous;
        } else {
            let growth = metadata_entry_bytes(&CONTACT_HISTORY, &key, &value)?.saturating_sub(
                self.host
                    .store
                    .metadata_size(&CONTACT_HISTORY, &key)
                    .await?
                    .unwrap_or(0),
            );
            let usage = self.host.store.storage_usage().await?;
            let available = usage
                .available_bytes()
                .saturating_sub(self.host.active_shard_reserved_bytes());
            if growth > available {
                return Err(LocalStoreError::CapacityExceeded {
                    requested_bytes: growth,
                    available_bytes: available,
                    budget_bytes: usage.budget_bytes,
                }
                .into());
            }
            let digest = Cid::from_draft_sha256(&value);
            let change = MetadataMutation::Put {
                namespace: CONTACT_HISTORY,
                key: key.clone(),
                value: value.into(),
                audit_cid: digest.clone(),
            };
            self.host
                .write_pin_metadata_and_flush_locked(&[], &[], &[change])
                .await?;
            if !self
                .host
                .store
                .is_metadata_durable(&CONTACT_HISTORY, &key)
                .await?
            {
                return Err(HistoryError::RecoveryRequired);
            }
            *self.recovery = Recovery::Current(Checkpoint(digest));
        }
        if self.closed.is_cancelled() {
            return Err(PublishError::ShutDown.into());
        }
        let _ = guard.disarm();
        Ok(())
    }
}

fn field(out: &mut Vec<u8>, data: &[u8]) {
    encode_uvarint(data.len() as u64, out);
    out.extend_from_slice(data);
}

fn timestamp(out: &mut Vec<u8>, time: Option<ContactTimeNs>) {
    out.push(u8::from(time.is_some()));
    if let Some(t) = time {
        encode_uvarint(t.0, out);
    }
}

fn encode(key: &[u8], clock: ContactClock, identities: &BTreeMap<PeerId, Identity>) -> Vec<u8> {
    let mut out = vec![1];
    out.extend_from_slice(key);
    timestamp(&mut out, clock.latest);
    out.push(u8::from(clock.time_lost));
    encode_uvarint(clock.fresh_from.0, &mut out);
    encode_uvarint(identities.len() as u64, &mut out);
    for (peer, identity) in identities {
        field(&mut out, peer.as_bytes());
        field(&mut out, &identity.verification_key);
        out.push(u8::from(identity.owner == Owner::Local));
        field(&mut out, identity.lineage.as_bytes());
        timestamp(&mut out, identity.last_service);
        encode_uvarint(identity.since.0, &mut out);
        match &identity.status {
            KeyStatus::AwaitingContact => out.push(0),
            KeyStatus::Active => out.push(1),
            KeyStatus::Withdrawn => out.push(2),
            KeyStatus::Retired(KeyLoss::Lost) => out.push(3),
            KeyStatus::Retired(KeyLoss::SuspectedCompromise) => out.push(4),
            KeyStatus::Retired(KeyLoss::StaleBackup) => out.push(5),
            KeyStatus::Disputed { predecessor } => {
                out.push(6);
                field(&mut out, predecessor.as_bytes());
            }
            KeyStatus::Rotated {
                successor,
                competing,
            } => {
                out.push(7);
                field(&mut out, successor.as_bytes());
                out.push(u8::from(competing.is_some()));
                if let Some(other) = competing {
                    field(&mut out, other.as_bytes());
                }
            }
        }
        out.push(u8::from(identity.record.is_some()));
        if let Some(record) = &identity.record {
            encode_uvarint(record.accepted.revision, &mut out);
            field(&mut out, &record.accepted.body_id);
            encode_uvarint(record.valid_until.0, &mut out);
            out.push(u8::from(record.conflicting.is_some()));
            if let Some(other) = &record.conflicting {
                field(&mut out, &other.body_id);
            }
        }
    }
    out
}

struct Input<'a>(&'a [u8]);

impl Input<'_> {
    fn tag(&mut self) -> Option<u8> {
        self.0.split_off_first().copied()
    }

    fn flag(&mut self) -> Option<bool> {
        match self.tag()? {
            0 => Some(false),
            1 => Some(true),
            _ => None,
        }
    }

    fn number(&mut self) -> Option<u64> {
        let (n, rest) = decode_uvarint(self.0).ok()?;
        self.0 = rest;
        Some(n)
    }

    fn field(&mut self, max: usize) -> Option<Bytes> {
        let len = usize::try_from(self.number()?).ok()?;
        if len == 0 || len > max {
            return None;
        }
        Some(Bytes::copy_from_slice(self.0.split_off(..len)?))
    }

    fn peer(&mut self) -> Option<PeerId> {
        PeerId::try_new(self.field(PeerId::MAX_LEN)?).ok()
    }

    fn timestamp(&mut self) -> Option<Option<ContactTimeNs>> {
        Some(if self.flag()? {
            Some(ContactTimeNs(self.number()?))
        } else {
            None
        })
    }

    fn status(&mut self) -> Option<KeyStatus> {
        Some(match self.tag()? {
            0 => KeyStatus::AwaitingContact,
            1 => KeyStatus::Active,
            2 => KeyStatus::Withdrawn,
            3 => KeyStatus::Retired(KeyLoss::Lost),
            4 => KeyStatus::Retired(KeyLoss::SuspectedCompromise),
            5 => KeyStatus::Retired(KeyLoss::StaleBackup),
            6 => KeyStatus::Disputed {
                predecessor: self.peer()?,
            },
            7 => KeyStatus::Rotated {
                successor: self.peer()?,
                competing: if self.flag()? {
                    Some(self.peer()?)
                } else {
                    None
                },
            },
            _ => return None,
        })
    }

    fn record(&mut self, max: usize) -> Option<ContactRecord> {
        let revision = self.number()?;
        Some(ContactRecord {
            accepted: ContactRevision {
                revision,
                body_id: self.field(max)?,
            },
            valid_until: ContactTimeNs(self.number()?),
            conflicting: if self.flag()? {
                Some(ContactRevision {
                    revision,
                    body_id: self.field(max)?,
                })
            } else {
                None
            },
        })
    }

    fn snapshot(
        &mut self,
        limits: HistoryLimits,
    ) -> Option<(ContactClock, BTreeMap<PeerId, Identity>)> {
        let clock = ContactClock {
            latest: self.timestamp()?,
            time_lost: self.flag()?,
            fresh_from: ContactTimeNs(self.number()?),
        };
        let count = usize::try_from(self.number()?).ok()?;
        if count > limits.max_keys {
            return None;
        }
        let mut identities = BTreeMap::new();
        for _ in 0..count {
            let id = self.peer()?;
            let identity = Identity {
                verification_key: self.field(limits.contact.max_bytes)?,
                owner: if self.flag()? {
                    Owner::Local
                } else {
                    Owner::Remote
                },
                lineage: self.peer()?,
                last_service: self.timestamp()?,
                since: ContactTimeNs(self.number()?),
                status: self.status()?,
                record: if self.flag()? {
                    Some(self.record(limits.contact.max_bytes)?)
                } else {
                    None
                },
            };
            if identities.insert(id, identity).is_some() {
                return None;
            }
        }
        self.0.is_empty().then_some((clock, identities))
    }
}

fn decode(
    bytes: &[u8],
    key: &[u8],
    limits: HistoryLimits,
) -> Result<(ContactClock, BTreeMap<PeerId, Identity>), HistoryError> {
    bytes
        .strip_prefix(&[1])
        .and_then(|rest| rest.strip_prefix(key))
        .and_then(|rest| Input(rest).snapshot(limits))
        .ok_or(HistoryError::RecoveryRequired)
}
