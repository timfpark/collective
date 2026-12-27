//! One public shard, independent of both the simulator seed and the fetch strategy.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use collective_host::encode_shard_object_stream_frame;
use collective_object::{
    BuiltShard, Cid, CompressionCodec, ManifestEntry, ManifestVerification, ObjectBounds,
    ShardBounds, ShardFormat, VerifiedManifest, WriteEncryption, build_shard, canonicalize_links,
    encode_object, verify_manifest, verify_manifest_entry_bytes,
};
use collective_sim::SimLocalStore;

use super::{Arm, DRAFT, Error};
use crate::config::sha256_hex;
use crate::experiment::object;
use crate::json::JsonValue as Json;
use crate::runner::seed_store_objects;

const LEAVES: u8 = 10;
const LEAF_BYTES: usize = 16 * 1024;
const ROOT_PAYLOAD: &str = "public-shard-transfer-v1";

pub(super) struct Fixture {
    pub shard: BuiltShard,
    manifest: VerifiedManifest,
    objects: BTreeMap<Cid, Arc<[u8]>>,
    pinned: Cid,
    pub local: BTreeSet<Cid>,
    pub missing: BTreeSet<Cid>,
}

impl Fixture {
    pub fn build() -> Result<Self, Error> {
        let encode = |links: &[Cid], bytes: &[u8]| {
            encode_object(
                links,
                bytes,
                CompressionCodec::NONE,
                WriteEncryption::None,
                &ObjectBounds::DRAFT_DEFAULT,
                DRAFT,
            )
        };
        let mut leaves = (0..LEAVES)
            .map(|i| encode(&[], &vec![i; LEAF_BYTES]))
            .collect::<Result<Vec<_>, _>>()?;
        let links = canonicalize_links(leaves.iter().map(|leaf| leaf.cid().clone()));
        let root = encode(&links, ROOT_PAYLOAD.as_bytes())?;
        let root_cid = root.cid().clone();
        // Pin a complete leaf. Pinning the root would protect the incoming
        // children independently of this admission's rollback.
        let pinned = leaves[0].cid().clone();
        let local = BTreeSet::from([root_cid.clone(), pinned.clone()]);
        leaves.push(root);
        let objects: BTreeMap<Cid, Arc<[u8]>> = leaves
            .iter()
            .map(|obj| (obj.cid().clone(), Arc::from(obj.raw_bytes())))
            .collect();
        let missing = objects
            .keys()
            .filter(|c| !local.contains(c))
            .cloned()
            .collect();
        let entries = objects
            .iter()
            .map(|(cid, raw)| ManifestEntry::new(cid.clone(), raw.len() as u64))
            .collect::<Result<Vec<_>, _>>()?;
        let bounds = &ShardBounds::DRAFT_DEFAULT;
        let shard = build_shard(
            ShardFormat::DRAFT_V1,
            entries,
            [root_cid],
            [],
            bounds,
            DRAFT,
        )?;
        let ManifestVerification::Complete(manifest) =
            verify_manifest(shard.descriptor(), shard.manifest().pages(), bounds, DRAFT)?
        else {
            return Err("incomplete transfer fixture manifest".into());
        };
        Ok(Self {
            shard,
            manifest,
            objects,
            pinned,
            local,
            missing,
        })
    }

    pub async fn seed(&self, store: &SimLocalStore, provider: bool) -> Result<(), Error> {
        let objects: Vec<_> = self
            .objects
            .iter()
            .filter(|(cid, _)| provider || self.local.contains(cid))
            .map(|(cid, raw)| (cid.clone(), Arc::clone(raw)))
            .collect();
        seed_store_objects(store, &objects, std::slice::from_ref(&self.pinned)).await?;
        Ok(())
    }

    pub fn verify(&self, cid: &Cid, raw: &[u8]) -> Result<(), Error> {
        let entry = self
            .manifest
            .get_entry(cid)
            .ok_or("object outside transfer manifest")?;
        verify_manifest_entry_bytes(entry, raw, &ShardBounds::DRAFT_DEFAULT, DRAFT)?;
        if raw != self.objects[cid].as_ref() {
            return Err(format!("transfer bytes differ for {cid}").into());
        }
        Ok(())
    }

    pub fn response_lengths(&self, cid: &Cid, arm: Arm) -> (u64, u64) {
        let raw = &self.objects[cid];
        let header = match arm {
            Arm::Point => 0,
            Arm::Stream | Arm::Pipeline => {
                encode_shard_object_stream_frame(cid, raw).len() - raw.len()
            }
        };
        (raw.len() as u64, header as u64)
    }

    /// Check the flushed snapshot independently of admission. The digest is
    /// over exact stored bytes in manifest order, not re-encoded objects.
    pub fn check_store(&self, store: &SimLocalStore, complete: bool) -> Result<String, Error> {
        let usage = store.usage_snapshot();
        let actual = store.durable_object_cids();
        if !usage.is_within_budget()
            || usage.has_unflushed_changes
            || store.durable_pinned_cids() != BTreeSet::from([self.pinned.clone()])
            || actual != store.live_object_cids()
            || (complete && !actual.iter().eq(self.objects.keys()))
            || (!complete && actual != self.local)
        {
            return Err("incorrect transfer inventory, pins, budget or flush state".into());
        }
        let mut bytes = Vec::new();
        for cid in actual {
            let raw = store
                .get_durable_object(&cid)
                .ok_or("missing durable transfer object")?;
            self.verify(&cid, &raw)?;
            bytes.extend_from_slice(&raw);
        }
        Ok(sha256_hex(&bytes))
    }

    pub fn to_json(&self) -> Json {
        let entries = self.manifest.entries().iter().map(|entry| {
            object([
                ("cid", Json::string(entry.object_cid().to_text())),
                ("raw_byte_length", Json::uint(entry.raw_byte_length())),
                (
                    "initially_local",
                    Json::Bool(self.local.contains(entry.object_cid())),
                ),
            ])
        });
        let local_bytes: u64 = self
            .local
            .iter()
            .map(|cid| self.objects[cid].len() as u64)
            .sum();
        object([
            ("id", Json::string(ROOT_PAYLOAD)),
            ("leaf_count", Json::uint(u64::from(LEAVES))),
            ("leaf_payload_bytes", Json::uint(LEAF_BYTES as u64)),
            ("pinned_cid", Json::string(self.pinned.to_text())),
            (
                "root_cid",
                Json::string(self.shard.descriptor().entry_roots()[0].to_text()),
            ),
            ("shard_id", Json::string(self.shard.shard_id().to_text())),
            (
                "manifest_root",
                Json::string(self.shard.manifest().manifest_root().to_text()),
            ),
            ("entries", Json::Array(entries.collect())),
            ("initial_verified_bytes", Json::uint(local_bytes)),
            (
                "requested_bytes",
                Json::uint(self.manifest.total_bytes() - local_bytes),
            ),
        ])
    }
}
