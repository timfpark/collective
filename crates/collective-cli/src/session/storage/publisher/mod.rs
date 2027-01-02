//! Owner-only publisher custody (ADRs 0013, 0026 and 0033). Inspection
//! and confirmation never activate a binding, sign a release or serve.
//! Only the local release coordinator may consume `prepare_install` under
//! the same write gate as the first release. No such command in the preview.

mod policy;
mod records;
mod recovery;
mod review;

use std::path::PathBuf;

use collective_object::public_collection::{Authority, Key, decode_collection_text};
use collective_object::{CollectionId, FormatPolicy::DurableOnly};
use collective_storage::{LocalStore, LocalStoreError, ProtectionError};
use collective_storage_fs::signing::{DailyKey, Lookup, Role, SigningProvider};
use collective_working_folder::catalog::MetadataPut;
use serde::{Deserialize, Serialize};

use super::{Failure, Target, owner::Work};
use policy::Verified;
pub(crate) use policy::{Proof, Successor};
use records::{
    BINDINGS, DISPUTES, HEADS, POLICIES, REPLACEMENTS, Roster, Scope, Source, binding, get, lookup,
    put, reserve_key, stage, vacant,
};
pub(super) use review::Review;

type Result<T> = std::result::Result<T, Failure>;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Request {
    pub folder: PathBuf,
    pub edition: u64,
    pub subtree: String,
    pub destination: Destination,
    pub evidence: Option<Proof>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) enum Destination {
    New {
        offline: Key,
    },
    Existing {
        collection: String,
    },
    Reopen {
        collection: String,
    },
    PrepareReplacement {
        collection: String,
    },
    DiscardReplacement {
        collection: String,
    },
    Recover {
        collection: String,
        endorsement: Approval,
    },
}

#[derive(Deserialize, Serialize)]
pub(crate) enum Approval {
    Daily,
    Detached(Vec<u8>),
}

impl Destination {
    fn id(&self) -> Result<Option<CollectionId>> {
        let text = match self {
            Self::New { .. } => return Ok(None),
            Self::Existing { collection }
            | Self::Reopen { collection }
            | Self::PrepareReplacement { collection }
            | Self::DiscardReplacement { collection }
            | Self::Recover { collection, .. } => collection,
        };
        decode_collection_text(text, DurableOnly)
            .map(Some)
            .map_err(|_| Failure::Policy)
    }

    fn recovery(&self) -> bool {
        matches!(
            self,
            Self::PrepareReplacement { .. }
                | Self::DiscardReplacement { .. }
                | Self::Recover { .. }
        )
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(crate) enum Status {
    Prepared,
    Reopened,
    AwaitingEndorsement,
    Discarded,
    Recovered,
}

pub(super) struct Owner<'a, P> {
    pub target: &'a Target,
    pub account_id: &'a dyn Fn() -> Result<[u8; 16]>,
    pub store: &'a dyn LocalStore,
    pub keys: &'a P,
    pub work: &'a Work,
}

#[derive(PartialEq, Eq)]
struct State {
    source: Source,
    verified: Verified,
    roster: Roster,
    publisher: Lookup,
    governor: Lookup,
    active: bool,
    retained: bool,
}

/// In-process only. No serialized token can authorize installation.
pub(super) struct Consent<'a> {
    request: &'a Request,
    state: State,
}

pub(super) enum Decision {
    Ready(Box<Installation>),
    AwaitingEndorsement,
    Discarded,
    Recovered,
}

impl Decision {
    pub fn status(&self) -> Status {
        match self {
            Self::Ready(plan) if plan.binding.is_some() => Status::Prepared,
            Self::Ready(_) => Status::Reopened,
            Self::AwaitingEndorsement => Status::AwaitingEndorsement,
            Self::Discarded => Status::Discarded,
            Self::Recovered => Status::Recovered,
        }
    }
}

/// The release coordinator stages these alongside its signed head, objects,
/// pins and receipt, then flushes the whole batch once or drops the handle.
/// An existing binding needs no new mapping. Never send these over IPC.
#[must_use]
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "only the release coordinator consumes this write set (#533)"
    )
)]
pub(super) struct Installation {
    pub authority: Authority,
    pub publisher: Lookup,
    pub binding: Option<MetadataPut>,
    pub policy: MetadataPut,
}

impl<P: SigningProvider> Owner<'_, P> {
    async fn source(&self, request: &Request) -> Result<Source> {
        self.work.check()?;
        let source = Source::read(
            &self.target.account,
            (self.account_id)()?,
            self.store,
            request,
        )
        .await?;
        self.work.check()?;
        Ok(source)
    }

    async fn policies(
        &self,
        id: &CollectionId,
        offered: Option<&Proof>,
        bound: bool,
    ) -> Result<(Verified, bool)> {
        let name = id.as_canonical_bytes();
        if self.store.get_metadata(&DISPUTES, name).await?.is_some() {
            return Err(Failure::Disputed);
        }
        let retained: Option<Proof> = get(self.store, &POLICIES, id).await?;
        let head = self.store.get_metadata(&HEADS, name).await?;
        if (bound && head.is_none()) || (head.is_some() && retained.is_none()) {
            return Err(Failure::Corrupt);
        }
        let evidence = offered.or(retained.as_ref()).ok_or(Failure::Policy)?;
        let prior = offered.and(retained.as_ref());
        let verified = match evidence.verify(id, prior, head.as_deref()) {
            Err(Failure::Disputed) => {
                // Only Reader can classify a fully endorsed fork. Preserve
                // the rival even if no local signer is authorized anymore.
                self.work.check()?;
                stage(self.store, put(DISPUTES, id, evidence)?).await?;
                self.store.flush().await?;
                return Err(Failure::Disputed);
            }
            result => result?,
        };
        if prior.is_some_and(|old| old != &verified.proof) {
            // Learning a higher verified floor must revoke the old signer
            // even if the binding review fails or is subsequently declined.
            // Any pending replacement prepared for an earlier epoch is now
            // either satisfied or superseded and must be cleared atomically.
            self.work.check()?;
            stage(self.store, put(POLICIES, id, &verified.proof)?).await?;
            if prior.is_some_and(|old| verified.proof.epochs.len() > old.epochs.len()) {
                self.store.delete_metadata(&REPLACEMENTS, name).await?;
            }
            self.store.flush().await?;
        }
        if prior.is_some_and(|old| evidence.epochs.len() < old.epochs.len()) {
            // A shorter chain can contribute a new verified endorsement,
            // never authorization to publish from an earlier epoch.
            return Err(Failure::Rollback);
        }
        Ok((verified, retained.is_some()))
    }

    async fn existing(
        &self,
        request: &Request,
        source: Source,
        id: &CollectionId,
        offered: Option<&Proof>,
    ) -> Result<State> {
        let active = binding(self.store, &source.scope, Some(id)).await?;
        if !active {
            match request.destination {
                Destination::New { .. } | Destination::Existing { .. } => {}
                Destination::DiscardReplacement { .. } => return Err(Failure::Recovery),
                _ => return Err(Failure::Authority),
            }
        }
        let (verified, retained) = self.policies(id, offered, active).await?;
        let (publisher, [first, second]) = verified.writer()?;
        let (governor, daily, offline) = match (
            lookup(self.store, Role::Governance, &first).await?,
            lookup(self.store, Role::Governance, &second).await?,
        ) {
            (Some(key), None) => (first, key, second),
            (None, Some(key)) => (second, key, first),
            _ => return Err(Failure::Authority),
        };
        let roster = Roster {
            publisher,
            governor,
            offline,
        };
        let signer = lookup(self.store, Role::Publisher, &publisher)
            .await?
            .ok_or(Failure::Authority)?;
        self.work.check()?;
        self.keys
            .with_key(&daily, |key| key.check(Role::Governance, &governor))?;
        let live = self
            .keys
            .with_key(&signer, |key| key.check(Role::Publisher, &publisher));
        match (request.destination.recovery(), live) {
            (true, Err(LocalStoreError::Protection(ProtectionError::MissingKey)))
            | (false, Ok(())) => {}
            (true, Ok(())) => return Err(Failure::Recovery),
            (_, Err(error)) => return Err(error.into()),
        }
        self.work.check()?;
        Ok(State {
            source,
            verified,
            roster,
            publisher: signer,
            governor: daily,
            active,
            retained,
        })
    }

    async fn require_new(&self, id: &CollectionId, scope: &Scope, roster: &Roster) -> Result<()> {
        if binding(self.store, scope, Some(id)).await? {
            return Err(Failure::PublisherConflict);
        }
        for ns in [POLICIES, DISPUTES, HEADS, REPLACEMENTS] {
            if self
                .store
                .get_metadata(&ns, id.as_canonical_bytes())
                .await?
                .is_some()
            {
                return Err(Failure::PublisherConflict);
            }
        }
        for key in [&roster.offline, &roster.governor, &roster.publisher] {
            vacant(self.store, key).await?;
        }
        Ok(())
    }

    async fn new_destination<'a>(
        &self,
        request: &'a Request,
        source: Source,
        offline: Key,
    ) -> Result<Consent<'a>> {
        if request.evidence.is_some() {
            return Err(Failure::Policy);
        }
        binding(self.store, &source.scope, None).await?;
        let publisher = DailyKey::generate(Role::Publisher)?;
        let governor = DailyKey::generate(Role::Governance)?;
        let verified = Proof::genesis(publisher.public(), governor.public(), offline)?;
        let id = &verified.authority.collection;
        let roster = Roster {
            publisher: publisher.public(),
            governor: governor.public(),
            offline,
        };
        self.require_new(id, &source.scope, &roster).await?;
        self.confirm(request, &verified.authority, &roster, false, None)?;
        if self.source(request).await? != source {
            return Err(Failure::ReviewChanged);
        }
        self.require_new(id, &source.scope, &roster).await?;
        // Journal only the unbound credentials and public evidence before
        // non-replacing provider writes. A one-sided change is recoverable
        // by exact identifier, never by generating a substitute.
        reserve_key(self.store, &publisher).await?;
        reserve_key(self.store, &governor).await?;
        stage(self.store, put(POLICIES, id, &verified.proof)?).await?;
        self.work.check()?;
        self.store.flush().await?;
        let state = State {
            source,
            verified,
            roster,
            publisher: publisher.lookup(),
            governor: governor.lookup(),
            active: false,
            retained: true,
        };
        for key in [publisher, governor] {
            self.work.check()?;
            (self.account_id)()?;
            self.keys.insert(key)?;
        }
        Ok(Consent { request, state })
    }

    pub(super) async fn review<'a>(&self, request: &'a Request) -> Result<Consent<'a>> {
        if request.destination.recovery() {
            return Err(Failure::Recovery);
        }
        let source = self.source(request).await?;
        if let Destination::New { offline } = request.destination {
            return self.new_destination(request, source, offline).await;
        }
        let id = request.destination.id()?.ok_or(Failure::Policy)?;
        let state = self
            .existing(request, source, &id, request.evidence.as_ref())
            .await?;
        self.confirm(
            request,
            &state.verified.authority,
            &state.roster,
            state.active,
            None,
        )?;
        Ok(Consent { request, state })
    }

    async fn recheck(&self, request: &Request, reviewed: &State) -> Result<()> {
        let source = self.source(request).await?;
        let current = self
            .existing(
                request,
                source,
                &reviewed.verified.authority.collection,
                (!reviewed.retained).then_some(&reviewed.verified.proof),
            )
            .await?;
        if &current != reviewed {
            return Err(Failure::ReviewChanged);
        }
        Ok(())
    }

    pub(super) async fn prepare_install(
        &self,
        Consent { request, state }: Consent<'_>,
    ) -> Result<Installation> {
        self.recheck(request, &state).await?;
        let id = &state.verified.authority.collection;
        Ok(Installation {
            binding: if state.active {
                None
            } else {
                Some(put(BINDINGS, id, &state.source.scope)?)
            },
            policy: put(POLICIES, id, &state.verified.proof)?,
            authority: state.verified.authority,
            publisher: state.publisher,
        })
    }

    pub(super) async fn execute(&self, request: &Request) -> Result<Decision> {
        if request.destination.recovery() {
            return self.recover(request).await;
        }
        let reviewed = self.review(request).await?;
        let installation = self.prepare_install(reviewed).await?;
        Ok(Decision::Ready(Box::new(installation)))
    }
}
