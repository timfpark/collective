//! Recovery keeps the collection, folder and governance quorum. Reserve one
//! exact successor before either governor endorses it. Only the detached
//! certificate, never the offline signer, enters the online workflow.

use collective_object::FormatPolicy::DurableOnly;
use collective_object::public_collection::{Authority, Endorsement, Key};
use collective_storage::{LocalStoreError, ProtectionError};
use collective_storage_fs::signing::{DailyKey, Role, SigningProvider};
use serde::{Deserialize, Serialize};

use super::policy::Verified;
use super::records::{POLICIES, REPLACEMENTS, get, lookup, put, reserve_key, stage};
use super::{Approval, Decision, Destination, Failure, Owner, Request, Result, State, Successor};

#[derive(Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
struct Replacement {
    publisher: Key,
    policy: Vec<u8>,
}

impl Replacement {
    fn verify(&self, state: &State, endorsement: &[u8]) -> Result<Verified> {
        let mut proof = state.verified.proof.clone();
        proof.epochs.push(vec![Successor {
            policy: self.policy.clone(),
            endorsement: endorsement.to_vec(),
        }]);
        let id = &state.verified.authority.collection;
        let verified = proof
            .verify(id, None, None)
            .map_err(|_| Failure::Recovery)?;
        if verified.writer()?.0 != self.publisher {
            return Err(Failure::Recovery);
        }
        Ok(verified)
    }
}

impl<P: SigningProvider> Owner<'_, P> {
    pub(super) async fn recover(&self, request: &Request) -> Result<Decision> {
        let id = request.destination.id()?.ok_or(Failure::Recovery)?;
        let source = self.source(request).await?;
        let state = self
            .existing(request, source, &id, request.evidence.as_ref())
            .await?;
        let pending: Option<Replacement> = get(self.store, &REPLACEMENTS, &id).await?;
        let decision = match (&request.destination, pending) {
            (Destination::PrepareReplacement { .. }, None) => {
                let key = DailyKey::generate(Role::Publisher)?;
                let publisher = key.public();
                let (authority, policy) = state.verified.replacement(publisher)?;
                self.confirm(request, &authority, &state.roster, true, Some(publisher))?;
                self.recheck(request, &state).await?;
                if self
                    .store
                    .get_metadata(&REPLACEMENTS, id.as_canonical_bytes())
                    .await?
                    .is_some()
                {
                    return Err(Failure::ReviewChanged);
                }
                // Track even a one-sided provider write, but only offer a
                // successor for endorsement once the key has been reopened.
                reserve_key(self.store, &key).await?;
                self.work.check()?;
                self.store.flush().await?;
                self.work.check()?;
                (self.account_id)()?;
                self.keys.insert(key)?;
                self.work.check()?;
                let item = put(REPLACEMENTS, &id, &Replacement { publisher, policy })?;
                stage(self.store, item).await?;
                self.work.check()?;
                self.store.flush().await?;
                return Ok(Decision::AwaitingEndorsement);
            }
            (Destination::DiscardReplacement { .. }, Some(pending)) => {
                self.review_replacement(request, &state, &pending).await?;
                Decision::Discarded
            }
            (Destination::Recover { endorsement, .. }, Some(pending)) => {
                let authority = self.review_replacement(request, &state, &pending).await?;
                let verified =
                    self.endorsed_replacement(&state, &pending, authority, endorsement)?;
                self.work.check()?;
                stage(self.store, put(POLICIES, &id, &verified.proof)?).await?;
                Decision::Recovered
            }
            _ => return Err(Failure::Recovery),
        };
        self.store
            .delete_metadata(&REPLACEMENTS, id.as_canonical_bytes())
            .await?;
        self.work.check()?;
        self.store.flush().await?;
        Ok(decision)
    }

    async fn check_replacement(
        &self,
        destination: &Destination,
        pending: &Replacement,
        state: &State,
    ) -> Result<Authority> {
        let (authority, raw) = state.verified.replacement(pending.publisher)?;
        if pending.policy != raw || pending.publisher == state.roster.publisher {
            return Err(Failure::Recovery);
        }
        let id = lookup(self.store, Role::Publisher, &pending.publisher)
            .await?
            .ok_or(Failure::Recovery)?;
        match self
            .keys
            .with_key(&id, |key| key.check(Role::Publisher, &pending.publisher))
        {
            Err(LocalStoreError::Protection(ProtectionError::MissingKey))
                if matches!(destination, Destination::DiscardReplacement { .. }) => {}
            result => result?,
        }
        Ok(authority)
    }

    async fn review_replacement(
        &self,
        request: &Request,
        state: &State,
        pending: &Replacement,
    ) -> Result<Authority> {
        let check = || self.check_replacement(&request.destination, pending, state);
        let authority = check().await?;
        if let Destination::Recover {
            endorsement: Approval::Detached(raw),
            ..
        } = &request.destination
        {
            pending.verify(state, raw)?;
        }
        self.confirm(
            request,
            &authority,
            &state.roster,
            true,
            Some(pending.publisher),
        )?;
        self.recheck(request, state).await?;
        let id = &state.verified.authority.collection;
        if get(self.store, &REPLACEMENTS, id).await?.as_ref() != Some(pending)
            || check().await? != authority
        {
            return Err(Failure::ReviewChanged);
        }
        self.work.check()?;
        Ok(authority)
    }

    fn endorsed_replacement(
        &self,
        state: &State,
        pending: &Replacement,
        authority: Authority,
        approval: &Approval,
    ) -> Result<Verified> {
        let certificate = match approval {
            Approval::Daily => self.keys.with_key(&state.governor, |key| {
                key.endorse(&state.roster.governor, authority)
            })?,
            Approval::Detached(raw) => {
                Endorsement::decode(raw, DurableOnly).map_err(|_| Failure::Recovery)?
            }
        };
        let raw = certificate
            .encode(DurableOnly)
            .map_err(|_| Failure::Recovery)?;
        pending.verify(state, &raw)
    }
}
