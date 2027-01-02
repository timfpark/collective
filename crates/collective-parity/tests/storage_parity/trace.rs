//! One synthetic public-v1 workload. Expected inventories are specified
//! independently of the operations and never inferred from a store's answer.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use collective_object::{
    Cid, CompressionCodec, EncodedObject, FormatPolicy, ObjectBounds, Schema, WriteEncryption,
    encode_object,
};
use collective_runtime::{ChaCha20Rng, DeterministicRng, DeterministicRngExt};
use collective_storage::{
    GcRetention, LocalStore, LocalStoreError as Error, MetadataNamespace, StorageUsage,
    metadata_entry_bytes, pin_record_bytes, plan_gc_sweep_in_store_with_policy,
};
use collective_storage_fs::RetentionSource;

use self::Version::*;
use super::{Failure, Result, require};

pub const SEED: u64 = 348;
pub const NS: MetadataNamespace = MetadataNamespace::from_static("synthetic.public.notes");
pub const PATH: &[u8] = b"/synthetic/public-parity/working/post.txt";
pub const NOTE: &[u8] = b"saved-note";
pub const BEFORE: &[u8] = b"synthetic note: before correction";
pub const AFTER: &[u8] = b"synthetic note: revised correction";
pub const TEMP: &[u8] = b"temporary-label";
pub const UUID: [u8; 16] = 0x04c2ee80_579f_4c70_befa_10aa016c4ce9_u128.to_be_bytes();

pub fn public_object(links: &[Cid], data: &[u8]) -> Result<EncodedObject> {
    let mut entity = Vec::new();
    Schema {
        namespace_uuid: UUID,
        entity_type: "public-parity",
        schema_version: 1,
    }
    .encode_prefix(&mut entity)?;
    entity.extend_from_slice(data);
    Ok(encode_object(
        links,
        &entity,
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::PUBLIC_V1,
        FormatPolicy::DurableOnly,
    )?)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Version {
    Empty,
    First,
    Edited,
    Released,
    Swept,
}

#[derive(Default)]
struct State {
    objects: BTreeSet<Cid>,
    pins: BTreeSet<Cid>,
    notes: BTreeMap<&'static [u8], Arc<[u8]>>,
}

pub struct Trace {
    pub raw: BTreeMap<Cid, Arc<[u8]>>,
    pub old: Cid,
    pub new: Cid,
    pub shared: Cid,
    pub cache: Cid,
    pub extra: Cid,
    pub binding: Cid,
    pub budget: u64,
    order: Vec<Cid>,
}

impl Trace {
    pub fn new() -> Result<Self> {
        let mut rng = ChaCha20Rng::from_seed_u64(SEED);
        let mut raw = BTreeMap::new();
        let mut add = |links: &[Cid], label: &[u8], size: usize| -> Result<Cid> {
            let mut data = label.to_vec();
            data.resize(label.len() + size, 0);
            rng.fill_bytes(&mut data[label.len()..]);
            let (cid, bytes) = public_object(links, &data)?.into_parts();
            cid.verify_raw_bytes_with_policy(&bytes, FormatPolicy::DurableOnly)?;
            raw.insert(cid.clone(), bytes.into());
            Ok(cid)
        };
        let shared = add(&[], b"synthetic public shared child", 64)?;
        let old = add(std::slice::from_ref(&shared), b"synthetic first root", 64)?;
        let new = add(std::slice::from_ref(&shared), b"synthetic second root", 192)?;
        let extra = add(&[], b"synthetic deleted object", 32)?;
        let cache = add(&[], b"synthetic disposable cache", 24 * 1024)?;
        let binding = add(&[], b"synthetic retained by metadata", 32)?;
        let mut order = vec![
            shared.clone(),
            binding.clone(),
            cache.clone(),
            extra.clone(),
        ];
        rng.shuffle(&mut order);
        order.push(old.clone());
        let mut trace = Self {
            raw,
            old,
            new,
            shared,
            cache,
            extra,
            binding,
            order,
            budget: 0,
        };
        trace.budget = trace.usage(Edited, Edited)?.live_bytes();
        Ok(trace)
    }

    fn state(&self, version: Version) -> State {
        if version == Empty {
            return State::default();
        }
        let mut state = State {
            objects: BTreeSet::from([self.shared.clone(), self.binding.clone()]),
            notes: BTreeMap::from([
                (PATH, self.binding.as_canonical_bytes().into()),
                (NOTE, if version == First { BEFORE } else { AFTER }.into()),
            ]),
            ..State::default()
        };
        if version != Swept {
            state.objects.extend([self.cache.clone(), self.old.clone()]);
        }
        if matches!(version, First | Edited) {
            state.pins.insert(self.old.clone());
        }
        if version == First {
            state.objects.insert(self.extra.clone());
            state.notes.insert(TEMP, TEMP.into());
        } else {
            state.objects.insert(self.new.clone());
            state.pins.insert(self.new.clone());
        }
        state
    }

    pub fn usage(&self, live: Version, durable: Version) -> Result<StorageUsage> {
        let mut usage = StorageUsage {
            budget_bytes: self.budget,
            has_unflushed_changes: live != durable,
            ..StorageUsage::default()
        };
        let (live, durable) = (self.state(live), self.state(durable));
        let size = |cid: &Cid| self.raw[cid].len() as u64;
        usage.live_object_bytes = live.objects.iter().map(size).sum();
        usage.durable_object_bytes = durable.objects.iter().map(size).sum();
        usage.volatile_object_bytes = live.objects.difference(&durable.objects).map(size).sum();
        usage.pinned_count = live.pins.len() as u64;
        usage.pinned_object_bytes = live.pins.iter().map(size).sum();
        usage.durable_pinned_object_bytes = durable.pins.iter().map(size).sum();
        usage.live_metadata_bytes = live.pins.iter().map(pin_record_bytes).sum();
        usage.durable_metadata_bytes = durable.pins.iter().map(pin_record_bytes).sum();
        usage.volatile_metadata_bytes = live
            .pins
            .difference(&durable.pins)
            .map(pin_record_bytes)
            .sum();
        for (key, value) in &durable.notes {
            usage.durable_metadata_bytes += metadata_entry_bytes(&NS, key, value)?;
        }
        for (key, value) in &live.notes {
            let charge = metadata_entry_bytes(&NS, key, value)?;
            usage.live_metadata_bytes += charge;
            if durable.notes.get(key) != Some(value) {
                usage.volatile_metadata_bytes += charge;
            }
        }
        Ok(usage)
    }

    pub async fn verify(&self, store: &dyn LocalStore, live: Version, durable: Version) -> Result {
        let usage = store.storage_usage().await?;
        require(
            usage.is_within_budget() && usage == self.usage(live, durable)?,
            "usage or budget",
        )?;
        let (live, durable) = (self.state(live), self.state(durable));
        require(
            store.list_object_cids().await?.iter().eq(&live.objects),
            "ordered objects",
        )?;
        require(store.pinned_cids().await? == live.pins, "pin inventory")?;
        for (cid, expected) in &self.raw {
            let present = live.objects.contains(cid);
            require(
                store.contains_object(cid).await? == present,
                "object presence",
            )?;
            require(
                store.is_pinned(cid).await? == live.pins.contains(cid),
                "pin lost",
            )?;
            require(
                store.is_object_durable(cid).await? == (present && durable.objects.contains(cid)),
                "object durability",
            )?;
            if present {
                let bytes = store.get_object(cid).await?;
                cid.verify_raw_bytes_with_policy(&bytes, FormatPolicy::DurableOnly)?;
                require(
                    &bytes == expected && store.object_size(cid).await? == expected.len() as u64,
                    "changed object",
                )?;
            } else {
                require(
                    store.get_object(cid).await == Err(Error::UnavailableLocally)
                        && store.object_size(cid).await == Err(Error::UnavailableLocally),
                    "false miss or unexpected object",
                )?;
            }
        }
        let keys = store.list_metadata_keys(&NS).await?;
        require(
            keys.iter()
                .map(AsRef::as_ref)
                .eq(live.notes.keys().copied()),
            "ordered metadata",
        )?;
        for key in [PATH, TEMP, NOTE] {
            let value = live.notes.get(key);
            let charge = value
                .map(|v| metadata_entry_bytes(&NS, key, v))
                .transpose()?;
            require(
                store.get_metadata(&NS, key).await?.as_ref() == value
                    && store.metadata_size(&NS, key).await? == charge
                    && store.is_metadata_durable(&NS, key).await?
                        == (value.is_some() && value == durable.notes.get(key)),
                "metadata or durability",
            )?;
        }
        Ok(())
    }

    pub async fn first(&self, store: &dyn LocalStore) -> Result {
        self.verify(store, Empty, Empty).await?;
        store.pin_object(&self.old).await?;
        store.pin_object(&self.old).await?;
        require(
            store.storage_usage().await?.live_bytes() == pin_record_bytes(&self.old)
                && store.get_object(&self.old).await == Err(Error::UnavailableLocally),
            "future pin",
        )?;
        require(
            store
                .put_object(&self.old, self.raw[&self.new].clone())
                .await
                .is_err_and(|e| e.is_corrupt_local_data())
                && !store.contains_object(&self.old).await?,
            "accepted mismatched bytes",
        )?;
        store
            .put_object(&self.cache, self.raw[&self.cache].clone())
            .await?;
        let blocked = plan_gc_sweep_in_store_with_policy(
            store,
            &store.pinned_cids().await?,
            &[],
            &ObjectBounds::PUBLIC_V1,
            FormatPolicy::DurableOnly,
        )
        .await
        .map_err(|_| Failure::Check("incomplete traversal"))?;
        require(
            !blocked.can_sweep()
                && blocked.sweep_cids.is_empty()
                && blocked.missing_retained.contains(&self.old)
                && blocked.uncertain_cids.contains(&self.cache),
            "sweep with missing pin",
        )?;
        for cid in &self.order {
            store.put_object(cid, self.raw[cid].clone()).await?;
        }
        store.put_metadata(&NS, TEMP, TEMP.into()).await?;
        store.put_metadata(&NS, NOTE, BEFORE.into()).await?;
        store
            .put_metadata(&NS, PATH, self.binding.as_canonical_bytes().into())
            .await?;
        self.verify(store, First, Empty).await?;
        store.flush().await?;
        self.verify(store, First, First).await
    }

    /// Leave the entire mixed batch unflushed for the caller's crash cut.
    pub async fn edit(&self, store: &dyn LocalStore) -> Result {
        require(
            store.delete_object(&self.old).await == Err(Error::Pinned(self.old.clone())),
            "pinned deletion",
        )?;
        store.delete_object(&self.extra).await?;
        store.delete_object(&self.extra).await?;
        store.delete_metadata(&NS, TEMP).await?;
        store
            .put_object(&self.new, self.raw[&self.new].clone())
            .await?;
        store.pin_object(&self.new).await?;
        store.put_metadata(&NS, NOTE, AFTER.into()).await?;
        // Exact fit: duplicate writes are free but a one-byte increase is not.
        store
            .put_object(&self.shared, self.raw[&self.shared].clone())
            .await?;
        store.pin_object(&self.new).await?;
        store.put_metadata(&NS, NOTE, AFTER.into()).await?;
        let over = [AFTER, b"!"].concat();
        require(
            store.put_metadata(&NS, NOTE, over.into()).await
                == Err(Error::CapacityExceeded {
                    requested_bytes: 1,
                    available_bytes: 0,
                    budget_bytes: self.budget,
                }),
            "over-quota replacement",
        )?;
        require(
            store
                .pin_object(&self.extra)
                .await
                .is_err_and(|e| e.is_capacity_exceeded())
                && store
                    .put_object(&self.extra, self.raw[&self.extra].clone())
                    .await
                    .is_err_and(|e| e.is_capacity_exceeded()),
            "over-quota admission",
        )?;
        self.verify(store, Edited, First).await
    }

    pub async fn release(&self, store: &dyn LocalStore) -> Result {
        self.verify(store, Edited, Edited).await?;
        store.unpin_object(&self.old).await?;
        self.verify(store, Released, Edited).await
    }

    pub async fn sweep_plan(&self, store: &dyn LocalStore) -> Result<Vec<Cid>> {
        self.verify(store, Released, Released).await?;
        let plan = plan_gc_sweep_in_store_with_policy(
            store,
            &store.pinned_cids().await?,
            &[GcRetention::Root(self.binding.clone())],
            &ObjectBounds::PUBLIC_V1,
            FormatPolicy::DurableOnly,
        )
        .await
        .map_err(|_| Failure::Check("retention traversal"))?;
        let expected = self.state(Swept).objects;
        require(
            plan.can_sweep()
                && plan.live_cids == expected
                && plan
                    .sweep_cids
                    .iter()
                    .eq(self.state(Released).objects.difference(&expected)),
            "unsafe sweep plan",
        )?;
        Ok(plan.sweep_cids)
    }
}

pub struct Claims;

impl RetentionSource for Claims {
    fn metadata(
        &self,
        ns: &MetadataNamespace,
        key: &[u8],
        value: &[u8],
    ) -> Result<Vec<GcRetention>, Error> {
        let invalid = || Error::CorruptLocalData("unexpected synthetic metadata".into());
        if ns != &NS {
            return Err(invalid());
        }
        match key {
            PATH => Ok(vec![GcRetention::Root(
                Cid::from_canonical_bytes_with_policy(value, FormatPolicy::DurableOnly)
                    .map_err(|_| invalid())?,
            )]),
            NOTE | TEMP => Ok(Vec::new()),
            _ => Err(invalid()),
        }
    }

    fn active(&self) -> Result<Vec<GcRetention>, Error> {
        Ok(Vec::new())
    }
}
