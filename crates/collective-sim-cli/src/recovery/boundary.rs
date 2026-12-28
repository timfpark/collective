//! Optional ADR 0013 probe. Keep the policy chain and E -> C -> R companion
//! outside the locked data edition and directory. Both arms seed and charge
//! exactly the same additional objects and use a separate writer RNG stream.

use std::collections::BTreeMap;
use std::sync::Arc;

use collective_host::{AccessGrantBuilder, DraftAccessGrantBuilder, Host};
use collective_object::{
    AccessEnvelope, Cid, Commit, CommitBounds, CompressionCodec, FormatPolicy, ObjectBounds,
    ObjectKey, ObjectRef, WriteEncryption, encode_access_envelope_object, encode_commit_object,
};
use collective_runtime::DeterministicRngExt;
use collective_storage::shard_index::ShardIndex;
use collective_storage::{CapacityBudget, PartitionConfig, PartitionCut, partition_dag};

use crate::runner::RunError;
use crate::stage2::ActiveEdition;

const GENESIS: &[u8] =
    include_bytes!("../../../../spec/vectors/draft-namespaced-policy-record-v0/valid/genesis.bin");
const POLICY: &[u8] =
    include_bytes!("../../../../spec/vectors/draft-namespaced-policy-record-v0/valid/rotation.bin");

#[derive(Default)]
pub(crate) struct Boundary {
    pub cuts: Vec<Arc<PartitionCut>>,
    objects: BTreeMap<Cid, Vec<u8>>,
}

fn invalid(err: impl std::fmt::Display) -> RunError {
    RunError::new(format!("ADR 0013 boundary fixture: {err}"))
}

impl Boundary {
    pub fn build(
        host: &Host,
        edition: &ActiveEdition,
        index: &ShardIndex,
        config: PartitionConfig,
    ) -> Result<Self, RunError> {
        let draft = FormatPolicy::AllowDraft;
        let bounds = &ObjectBounds::DRAFT_DEFAULT;
        let mut rng = host
            .rng_source()
            .crypto_stream(&format!("boundary-{}", edition.edition_index));
        let key = ObjectKey::from_array(rng.fill_array());
        let recipient = ObjectKey::from_array(rng.fill_array());
        let commit = Commit::new_with_format(
            host.config().history_format,
            edition.root_ref.clone(),
            vec![],
            None,
            "archive",
            None,
            &CommitBounds::DRAFT_DEFAULT,
        )
        .map_err(invalid)?;
        let encoded = encode_commit_object(
            &commit,
            CompressionCodec::NONE,
            WriteEncryption::DraftAeadV1 {
                key: &key,
                nonce: rng.fill_array(),
            },
            bounds,
            &CommitBounds::DRAFT_DEFAULT,
            draft,
        )
        .map_err(invalid)?;
        let target = ObjectRef::keyed(encoded.cid().clone(), key);
        let slots = DraftAccessGrantBuilder::new([recipient])
            .build_slots(&target, &mut rng)
            .map_err(invalid)?;
        let envelope = AccessEnvelope::new_with_format(
            host.config().access_envelope_format,
            target.cid().clone(),
            slots,
            vec![],
            None,
        )
        .map_err(invalid)?;
        let outer = encode_access_envelope_object(&envelope, CompressionCodec::NONE, bounds, draft)
            .map_err(invalid)?;
        let entry = outer.cid().clone();
        let policy_id = Cid::from_draft_sha256(POLICY);
        let objects = BTreeMap::from([
            (Cid::from_draft_sha256(GENESIS), GENESIS.to_vec()),
            (policy_id.clone(), POLICY.to_vec()),
            encoded.into_parts(),
            outer.into_parts(),
        ]);
        let mut cuts = partition_dag(&policy_id, &objects, config)
            .map_err(invalid)?
            .cuts()
            .to_vec();
        let wrapped = index.advance(&entry, &objects).map_err(invalid)?;
        let boundary = wrapped
            .partition()
            .cuts()
            .iter()
            .find(|c| c.owned.contains(&entry))
            .ok_or_else(|| invalid("missing envelope cut"))?;
        if boundary.owned.len() != 2
            || !boundary.owned.contains(target.cid())
            || boundary.shard.descriptor().stop_boundaries()
                != std::slice::from_ref(edition.root_ref.cid())
        {
            return Err(invalid(
                "commit failed to hand off to the original data root",
            ));
        }
        cuts.push(Arc::clone(boundary));
        Ok(Self { cuts, objects })
    }

    pub async fn seed(&self, host: &Host) -> Result<(), RunError> {
        if self.objects.is_empty() {
            return Ok(());
        }
        let store = host.store();
        let mut delta = 0;
        for (cid, raw) in &self.objects {
            if !store.contains_object(cid).await.map_err(invalid)? {
                delta += raw.len() as u64;
            }
        }
        let usage = store.storage_usage().await.map_err(invalid)?;
        CapacityBudget::new(usage.budget_bytes)
            .check_addition(usage.live_bytes(), delta)
            .map_err(invalid)?;
        for (cid, raw) in &self.objects {
            store
                .put_object(cid, Arc::from(raw.as_slice()))
                .await
                .map_err(invalid)?;
        }
        store.flush().await.map_err(invalid)
    }
}
