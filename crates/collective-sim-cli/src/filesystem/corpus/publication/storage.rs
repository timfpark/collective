//! Sample on durable transitions. The scope split is a second view of the
//! same inventory as Stage 2; shared objects go to the approved side once.

use std::collections::{BTreeMap, BTreeSet};

use collective_host::{Host, RetireOptions};
use collective_object::Cid;
use collective_runtime::Clock;
use collective_sim::{HostContext, SimLocalStore};
use collective_storage::StorageUsage;

use crate::stage2::storage::{Charges, Role};

use super::fixture::{Plan, Release, Save};
use super::{Error, GENESIS, Json, object};

#[derive(Default)]
struct Scope {
    approved: u128,
    private: u128,
    shared: u128,
    local_metadata: u128,
}

#[derive(Default)]
pub(super) struct Ledger {
    pins: BTreeSet<Cid>,
    local: BTreeSet<Cid>,
    public: BTreeSet<Cid>,
    latest_local: BTreeSet<Cid>,
    latest_public: BTreeSet<Cid>,
    orphaned: BTreeSet<Cid>,
    last_ns: u64,
    last: Charges,
    scope: Scope,
    total: Charges,
    weighted: Scope,
    save_metadata: u64,
    mapping_metadata: u64,
    pub peak: u64,
    retired: u64,
    reclaimed: u64,
}

impl Ledger {
    pub fn check(&mut self, store: &SimLocalStore) -> Result<StorageUsage, Error> {
        let usage = store.usage_snapshot();
        if !usage.is_within_budget() {
            return Err("live or durable publication budget exceeded".into());
        }
        self.peak = self.peak.max(usage.live_bytes()).max(usage.durable_bytes());
        Ok(usage)
    }

    pub fn save(&mut self, save: &Save, metadata: u64) {
        self.pins.insert(save.cid.clone());
        self.local.insert(save.cid.clone());
        self.latest_local = save.tree.objects.keys().cloned().collect();
        self.local.extend(self.latest_local.iter().cloned());
        self.save_metadata += metadata;
    }

    pub fn policy(&mut self) {
        let cid = Cid::from_draft_sha256(GENESIS);
        self.pins.insert(cid.clone());
        self.public.insert(cid);
    }

    pub fn release(&mut self, release: &Release, mapping: u64) {
        self.policy();
        self.pins.insert(release.commit.clone());
        self.pins.extend(release.index.clone());
        self.public.extend(release.grant.keys().cloned());
        self.latest_public = release.tree.objects.keys().cloned().collect();
        self.mapping_metadata += mapping;
    }

    fn private_metadata(&self) -> u64 {
        self.save_metadata + self.mapping_metadata
    }

    pub fn byte_ns(&self) -> u128 {
        self.total.durable()
    }

    pub fn approved_byte_ns(&self) -> u128 {
        self.weighted.approved
    }

    pub fn sample(&mut self, ctx: &HostContext, plan: &Plan) -> Result<(), Error> {
        let now = ctx.clock().now().as_nanos();
        let ns = u128::from(
            now.checked_sub(self.last_ns)
                .ok_or("backwards storage clock")?,
        );
        self.total.accrue(&self.last, ns);
        self.weighted.approved += self.scope.approved * ns;
        self.weighted.private += self.scope.private * ns;
        self.weighted.shared += self.scope.shared * ns;
        self.weighted.local_metadata += self.scope.local_metadata * ns;
        self.last_ns = now;

        let store = ctx.store();
        let usage = self.check(store)?;
        let inventory = store.durable_object_cids();
        let expected = self.public.union(&self.local).chain(&self.orphaned);
        if inventory != expected.cloned().collect() || store.durable_pinned_cids() != self.pins {
            return Err("lost pin, missing retained object or unexpected stored bytes".into());
        }
        let mut roles = BTreeMap::new();
        let mut scope = Scope {
            local_metadata: self.private_metadata().into(),
            ..Scope::default()
        };
        let mut garbage = 0;
        for cid in &inventory {
            let bytes = store
                .get_durable_object(cid)
                .ok_or("missing durable object")?
                .len() as u128;
            if self.orphaned.contains(cid) {
                garbage += bytes;
                roles.insert(cid, Role::Retired);
                continue;
            }
            if self.public.contains(cid) {
                scope.approved += bytes;
                if self.local.contains(cid) {
                    scope.shared += bytes;
                }
            } else {
                scope.private += bytes;
            }
            let role = match plan.content.get(cid) {
                Some(&bytes) => Role::Leaf {
                    current: self.latest_public.contains(cid) || self.latest_local.contains(cid),
                    bytes,
                },
                None => Role::Framing,
            };
            roles.insert(cid, role);
        }
        self.last = Charges::snapshot(store, &roles, None)?;
        if self.last.unknown != 0
            || self.private_metadata() > usage.durable_metadata_bytes
            || scope.approved + scope.private + garbage != u128::from(usage.durable_object_bytes)
        {
            return Err("unreconciled publication storage or corrupt object".into());
        }
        self.scope = scope;
        Ok(())
    }

    pub async fn retire(&mut self, host: &Host, plan: &Plan) -> Result<(), Error> {
        let [p1, p2] = &plan.releases;
        let result = host
            .retire_root(&p1.commit, &RetireOptions::unpin_only())
            .await?;
        self.pins.remove(&p1.commit);
        self.public = p2.grant.keys().cloned().collect();
        self.orphaned = p1
            .grant
            .keys()
            .filter(|c| !self.local.contains(*c) && !self.public.contains(*c))
            .cloned()
            .collect();
        self.retired = self.orphaned.iter().map(|c| p1.grant[c].len() as u64).sum();
        if result.remaining_orphaned_bytes != self.retired
            || result
                .remaining_orphaned_cids
                .into_iter()
                .collect::<BTreeSet<_>>()
                != self.orphaned
            || result.reclaimed_bytes != 0
        {
            return Err("retirement crossed a surviving obligation".into());
        }
        Ok(())
    }

    pub async fn collect(&mut self, host: &Host) -> Result<(), Error> {
        let result = host
            .collect_garbage(&RetireOptions::collect_unreferenced())
            .await?;
        if result.reclaimed_bytes != self.retired
            || result.deleted_cids.into_iter().collect::<BTreeSet<_>>() != self.orphaned
        {
            return Err("reclamation did not match retired bytes".into());
        }
        self.reclaimed = result.reclaimed_bytes;
        self.orphaned.clear();
        Ok(())
    }

    pub fn json(&self) -> Json {
        object([
            ("end_ns", Json::uint(self.last_ns)),
            ("peak_bytes", Json::uint(self.peak)),
            ("final_bytes", Json::uint128(self.last.durable())),
            ("save_metadata_bytes", Json::uint(self.save_metadata)),
            ("mapping_outcome_bytes", Json::uint(self.mapping_metadata)),
            ("retired_unique_bytes", Json::uint(self.retired)),
            ("reclaimed_bytes", Json::uint(self.reclaimed)),
            (
                "approved_object_byte_ns",
                Json::uint128(self.weighted.approved),
            ),
            (
                "private_only_object_byte_ns",
                Json::uint128(self.weighted.private),
            ),
            (
                "shared_within_approved_byte_ns",
                Json::uint128(self.weighted.shared),
            ),
            (
                "private_metadata_byte_ns",
                Json::uint128(self.weighted.local_metadata),
            ),
            ("categories", self.total.json()),
        ])
    }
}
