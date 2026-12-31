//! Local saves and a disjoint pending public tip. All additional rows are
//! disposable simulator accounting fixtures, not account-store formats.

use std::sync::Arc;

use collective_host::{
    CollectionVerifier, CommitBounds, CommitOptions, CommitParentRef, HeadDurability, HistoryIndex,
    HistoryIndexOptions,
};
use collective_object::{
    Cid, CollectionBounds, CollectionId, CollectionIdVersion, GovernancePublicKey, HashAlgorithm,
    HeadVersion, PolicyChainInput, PublisherPublicKey, PublisherSignature, SignatureBytes,
    SignedHead, SignedHeadParams, compute_signed_head_hash, decode_signed_head, encode_signed_head,
    encode_signed_head_body, signed_head_signing_transcript,
};
use collective_runtime::Clock;
use collective_storage::{LocalStore, MetadataNamespace, metadata_entry_bytes};

use super::super::graph::Graph;
use super::fixture::{Plan, Release, Save};
use super::network::walk_release;
use super::{DRAFT, Error, GENESIS, Json, Site, object, sha256_hex};
use crate::runner::seed_store_objects;

pub(super) const BOUNDS: CollectionBounds = CollectionBounds::DRAFT_DEFAULT;
pub(super) const LIMIT: u64 = 8 * 1024;
const FOLDER: &[u8] = b"private:folder";
const PENDING: &[u8] = b"private:release";
const RESERVED: &[u8] = b"private:reservation";
const LABELS: MetadataNamespace = MetadataNamespace::from_static("experiment.editions");
const RESULTS: MetadataNamespace = MetadataNamespace::from_static("experiment.releases");

pub(super) fn collection() -> Result<CollectionId, Error> {
    Ok(CollectionId::from_genesis_policy_bytes(
        CollectionIdVersion::DRAFT_V1,
        HashAlgorithm::DRAFT_SHA256,
        GENESIS,
        DRAFT,
    )?)
}

// The role-separated test-vector convention, not real signatures.
pub(super) struct Verify;

pub(super) fn ticket(key: &PublisherPublicKey, body: &[u8]) -> Cid {
    Cid::from_draft_sha256(&[b"fixture-pub-sig-v1\0".as_slice(), key.as_bytes(), body].concat())
}

impl CollectionVerifier for Verify {
    fn verify_governance(&self, key: &GovernancePublicKey, body: &[u8], sig: &[u8]) -> bool {
        Cid::from_draft_sha256(&[b"fixture-gov-sig-v1\0".as_slice(), key.as_bytes(), body].concat())
            .digest()
            == sig
    }

    fn verify_publisher(&self, key: &PublisherPublicKey, body: &[u8], sig: &[u8]) -> bool {
        ticket(key, body).digest() == sig
    }
}

#[derive(Debug, PartialEq)]
pub(super) struct Published {
    pub head: SignedHead,
    pub raw: Vec<u8>,
    pub reservation: u64,
    pub reservation_flushes: u64,
    pub mapping: u64,
    staging: u64,
    pub added: u64,
    pub metadata: u64,
    pub reused: u64,
    pub new_tree_bytes: u64,
}

impl Published {
    pub fn json(&self) -> Json {
        object([
            ("head_sha256", Json::string(sha256_hex(&self.raw))),
            ("signed_bytes", Json::uint(self.raw.len() as u64)),
            ("new_object_bytes", Json::uint(self.added)),
            ("new_tree_bytes", Json::uint(self.new_tree_bytes)),
            ("reused_tree_bytes", Json::uint(self.reused)),
            ("metadata_delta_bytes", Json::uint(self.metadata)),
            ("staging_bytes", Json::uint(self.staging)),
            ("reservation_bytes", Json::uint(self.reservation)),
            ("reservation_flushes", Json::uint(self.reservation_flushes)),
            ("mapping_outcome_bytes", Json::uint(self.mapping)),
        ])
    }
}

#[derive(Debug, PartialEq)]
pub(super) struct Recovery {
    pub verification: Json,
    pub outcome_bytes: u64,
}

fn outcome(source: &Save, head: &SignedHead) -> Result<Arc<[u8]>, Error> {
    let hash = compute_signed_head_hash(head, HashAlgorithm::DRAFT_SHA256, DRAFT)?;
    Ok([
        source.cid.as_canonical_bytes(),
        head.target_cid().as_canonical_bytes(),
        hash.as_canonical_bytes(),
    ]
    .concat()
    .into())
}

impl Site {
    pub async fn import(&self, tree: &Graph) -> Result<(), Error> {
        let objects: Vec<_> = tree
            .objects
            .iter()
            .map(|(cid, raw)| (cid.clone(), raw.clone()))
            .collect();
        seed_store_objects(self.ctx.store(), &objects, &[]).await?;
        Ok(())
    }

    pub async fn save(&mut self, plan: &Plan, i: usize) -> Result<(), Error> {
        let save = &plan.saves[i];
        let store = self.ctx.store();
        let prior = self.host.pending_local_commit(FOLDER).await?;
        let parents = prior
            .map(|tip| CommitParentRef::bare(tip.commit_cid))
            .into_iter()
            .collect();
        let before = store.usage_snapshot().durable_metadata_bytes;
        self.import(&save.tree).await?;
        store
            .put_metadata(
                &LABELS,
                &save.number.to_be_bytes(),
                save.cid.as_canonical_bytes().into(),
            )
            .await?;
        let saved = self
            .host
            .commit_edition(
                parents,
                save.tree.root.clone(),
                &save.note,
                &CommitOptions::new()
                    .with_local_tip_key(FOLDER)
                    .with_pin_roots(true),
            )
            .await?;
        if saved.target_cid() != &save.cid {
            return Err("folder save lost its parent, root or note".into());
        }
        self.ledger
            .save(save, store.usage_snapshot().durable_metadata_bytes - before);
        self.ledger.sample(&self.ctx, plan)
    }

    pub async fn publish(
        &mut self,
        plan: &Plan,
        release: &Release,
        source: Option<&Save>,
    ) -> Result<Published, Error> {
        let store = self.ctx.store();
        let before = self.ledger.check(store)?;
        let reused = release
            .tree
            .objects
            .iter()
            .filter(|(cid, _)| store.contains_durable_object(cid))
            .map(|(_, raw)| raw.len() as u64)
            .sum();
        let root = if let Some(save) = source {
            if store
                .get_durable_metadata(&LABELS, &save.number.to_be_bytes())
                .as_deref()
                != Some(save.cid.as_canonical_bytes())
            {
                return Err("selected label does not identify the reviewed save".into());
            }
            Plan::select(store, save, release)?
        } else {
            self.import(&release.tree).await?;
            release.tree.root.clone()
        };
        let new_tree_bytes =
            store.usage_snapshot().durable_object_bytes - before.durable_object_bytes;
        let id = collection()?;
        if release.number == 1 {
            self.host
                .accept_policy_chain(&id, PolicyChainInput::genesis_only(GENESIS), &Verify)
                .await?;
        }
        let state = self.host.collection_state(&id, &Verify).await?;
        let previous = state.latest_verified_head.as_ref();
        if previous.map(SignedHead::target_cid) != release.parent.as_ref() {
            return Err("public predecessor differs from the review".into());
        }
        let parents = previous
            .map(|h| CommitParentRef::bare(h.target_cid().clone()))
            .into_iter()
            .collect();
        let commit = self
            .host
            .commit_edition(
                parents,
                root,
                release.title,
                &CommitOptions::new()
                    .with_local_tip_key(PENDING)
                    .with_pin_roots(true),
            )
            .await?;
        if commit.target_cid() != &release.commit {
            return Err("installed a different publication from the clean import".into());
        }
        if let Some(index) = &release.index {
            let page = HistoryIndex::new(
                vec![commit.target_cid().clone()],
                previous.and_then(SignedHead::history_index).cloned(),
                &CommitBounds::DRAFT_DEFAULT,
            )?;
            let saved = self
                .host
                .write_history_index(page, &HistoryIndexOptions::new().with_pin_root(true))
                .await?;
            if &saved.cid != index {
                return Err("archive differs from the approved public window".into());
            }
        }
        let chain = &state.policy_chain;
        let signer = chain
            .active_policy()
            .publisher_keys()
            .first()
            .ok_or("missing publisher")?;
        let mut params = SignedHeadParams {
            head_version: HeadVersion::DRAFT_V1,
            collection_id: id.clone(),
            policy_seq: chain.active_policy_seq(),
            policy_cid: chain.active_policy_cid().clone(),
            seq: previous.map_or(1, |h| h.seq() + 1),
            target_cid: commit.target_cid().clone(),
            prev_head_hash: previous
                .map(|h| compute_signed_head_hash(h, chain.active_hash_algorithm(), DRAFT))
                .transpose()?,
            history_index: release.index.clone(),
            issued_at: None,
            valid_until: None,
            publisher_signatures: vec![PublisherSignature {
                public_key: signer.clone(),
                signature: SignatureBytes::from_slice(&[0; 32], &BOUNDS)?,
            }],
        };
        let draft = SignedHead::new(params.clone(), &BOUNDS, DRAFT)?;
        let mut reservation = 0;
        let mut reservation_flushes = 0;
        let mut mapping = 0;
        if let Some(save) = source {
            let value = [
                save.cid.as_canonical_bytes(),
                &encode_signed_head_body(&draft),
            ]
            .concat();
            if store.get_metadata(&RESULTS, RESERVED).await?.is_some() {
                return Err("overlapping publication reservation".into());
            }
            let prior = store.usage_snapshot().durable_metadata_bytes;
            store.put_metadata(&RESULTS, RESERVED, value.into()).await?;
            store.flush().await?;
            reservation_flushes += 1;
            reservation = store.usage_snapshot().durable_metadata_bytes - prior;
            if reservation > LIMIT || reservation == 0 {
                return Err("oversize or missing publication reservation".into());
            }
        }
        let staging = self.ledger.check(store)?.live_bytes() - before.live_bytes();
        let transcript = signed_head_signing_transcript(&draft);
        params.publisher_signatures[0].signature =
            SignatureBytes::from_slice(ticket(signer, &transcript).digest(), &BOUNDS)?;
        let head = SignedHead::new(params, &BOUNDS, DRAFT)?;
        if let Some(save) = source {
            // One simulator writer, no intervening operation: these volatile
            // changes cross the same barrier as publish_head's decision.
            let key = release.number.to_be_bytes();
            let result = outcome(save, &head)?;
            mapping = metadata_entry_bytes(&RESULTS, &key, &result)?;
            if mapping > LIMIT {
                return Err("publication outcome exceeded the metadata limit".into());
            }
            store.delete_metadata(&RESULTS, RESERVED).await?;
            store.put_metadata(&RESULTS, &key, result).await?;
        }
        let receipt = self
            .host
            .publish_head(&id, &head, Some(PENDING), &Verify, None, async |_| {
                Ok(Vec::new())
            })
            .await?;
        if receipt
            != (HeadDurability::LocalOnly {
                advertisement_error: None,
            })
            || self.host.pending_local_commit(PENDING).await?.is_some()
            || self
                .host
                .pending_local_commit(FOLDER)
                .await?
                .as_ref()
                .map(|tip| &tip.commit_cid)
                != source.map(|s| &s.cid)
        {
            return Err("publication consumed the wrong tip or claimed delivery".into());
        }
        if let Some(save) = source
            && (store.get_durable_metadata(&RESULTS, &release.number.to_be_bytes())
                != Some(outcome(save, &head)?)
                || store.get_durable_metadata(&RESULTS, RESERVED).is_some())
        {
            return Err("release mapping and head did not flush together".into());
        }
        let raw = encode_signed_head(&head, &BOUNDS, DRAFT)?;
        plan.check_raw(&raw)?;
        self.ledger.release(release, mapping);
        self.ledger.sample(&self.ctx, plan)?;
        let after = store.usage_snapshot();
        Ok(Published {
            head,
            raw,
            reservation,
            reservation_flushes,
            mapping,
            staging,
            reused,
            new_tree_bytes,
            added: after.durable_object_bytes - before.durable_object_bytes,
            metadata: after.durable_metadata_bytes - before.durable_metadata_bytes,
        })
    }

    /// Lost acknowledgement after P2's barrier. Reopen and match the
    /// operation; never re-sign or walk a historical parent tree on retry.
    pub async fn recover(
        &self,
        plan: &Plan,
        installed: &Published,
        source: Option<&Save>,
    ) -> Result<Recovery, Error> {
        let start = self.ctx.clock().now();
        let store = self.ctx.store();
        let id = collection()?;
        let raw = store
            .get_durable_metadata(
                &MetadataNamespace::COLLECTION_HEADS,
                id.as_canonical_bytes(),
            )
            .ok_or("lost published head")?;
        let recovered = decode_signed_head(&raw, &BOUNDS, DRAFT)?;
        let state = self.host.collection_state(&id, &Verify).await?;
        if recovered != installed.head
            || state.latest_verified_head.as_ref() != Some(&recovered)
            || state.active_readable_head.as_ref() != Some(&recovered)
            || store.get_durable_metadata(&RESULTS, RESERVED).is_some()
        {
            return Err("lost or ambiguous release after restart".into());
        }
        let release = &plan.releases[1];
        let mut outcome_bytes = 0;
        if let Some(save) = source {
            let decision = store
                .get_durable_metadata(&RESULTS, &release.number.to_be_bytes())
                .ok_or("no outcome for the interrupted release")?;
            outcome_bytes = decision.len() as u64;
            if decision != outcome(save, &recovered)?
                || self
                    .host
                    .pending_local_commit(FOLDER)
                    .await?
                    .map(|p| p.commit_cid)
                    != Some(save.cid.clone())
            {
                return Err("lost release mapping or folder tip".into());
            }
        }
        let walk = walk_release(&self.host, &recovered).await?;
        if walk.objects != release.grant
            || walk.remote != 0
            || walk.local != release.grant.len() as u64
        {
            return Err("incomplete, repeated or non-local recovery walk".into());
        }
        Ok(Recovery {
            outcome_bytes,
            verification: object([
                ("verified_object_reads", Json::uint(walk.local)),
                (
                    "verified_object_bytes",
                    Json::uint(walk.objects.values().map(|raw| raw.len() as u64).sum()),
                ),
                ("head_bytes", Json::uint(raw.len() as u64)),
                ("elapsed_ns", Json::uint(self.ctx.clock().now().0 - start.0)),
            ]),
        })
    }
}
