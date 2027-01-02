//! Fixed full-copy placement fixture, not a discovery or redundancy proposal.
//! Keep existing copies, stripe deficits by entry CID over the manifest's
//! participants (volunteers first), and count sleeping disks until departure.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use collective_host::recovery::ShardRole;
use collective_host::{Host, SHARD_RETENTION_NAMESPACE, ShardReleaseOptions};
use collective_object::Cid;
use collective_runtime::{Clock, DeterministicRng, DurationNs, Semaphore};
use collective_sim::{HostId, Simulator};
use collective_storage::shard_index::ShardIndex;
use collective_storage::{FnRawObjectLookup, PartitionCut, partition_dag};
use collective_transport::PeerId;

use super::transfer::{Node, PullError};
use super::wire::{CUT, peer, records};
use super::{Catalog, Trial};
use crate::config::{ReplicationScheduleSpec, ScenarioManifest};
use crate::recovery::{Boundary, Delivered, Snapshot, Stripe, Target};
use crate::runner::{RunError, record_fatal};
use crate::stage2::Stage2Observer;

pub(crate) struct Placement {
    trial: Trial,
    nodes: Vec<Node>,
    schedule: ReplicationScheduleSpec,
    observer: Stage2Observer,
    fatal: Arc<Mutex<Option<RunError>>>,
    initial_delay: Vec<DurationNs>,
    wake_delay: Vec<DurationNs>,
}

pub(super) struct Initial<'a> {
    pub schedule: &'a ReplicationScheduleSpec,
    pub end_ns: u64,
    pub publisher: usize,
    pub holders: BTreeSet<usize>,
    pub roots: &'a [Cid],
}

struct Job {
    edition: usize,
    cut: Arc<PartitionCut>,
    target: Target,
}

fn host(i: usize) -> HostId {
    HostId::new(i as u64)
}

impl Trial {
    pub(crate) fn start(
        &self,
        manifest: &ScenarioManifest,
        roots: &[Cid],
        hosts: &[Arc<Host>],
        observer: &Stage2Observer,
        fatal: &Arc<Mutex<Option<RunError>>>,
        sim: &mut Simulator,
    ) -> Result<Arc<Placement>, RunError> {
        let schedule = manifest
            .replication
            .as_ref()
            .filter(|r| r.enabled)
            .ok_or_else(|| RunError::new("shard trials require a replication schedule"))?;
        self.place(
            Initial {
                schedule,
                end_ns: manifest.windows.t_end_ns(),
                publisher: manifest.dataset.publisher_hosts()[0],
                holders: manifest.dataset.initial_holder_hosts(),
                roots,
            },
            hosts,
            observer,
            fatal,
            sim,
        )
    }

    pub(super) fn place(
        &self,
        setup: Initial<'_>,
        hosts: &[Arc<Host>],
        observer: &Stage2Observer,
        fatal: &Arc<Mutex<Option<RunError>>>,
        sim: &mut Simulator,
    ) -> Result<Arc<Placement>, RunError> {
        let Initial {
            schedule,
            end_ns,
            publisher,
            holders,
            roots,
        } = setup;
        let mut nodes = Vec::new();
        for (i, h) in hosts.iter().enumerate() {
            nodes.push(Node {
                host: Arc::clone(h),
                store: sim.host_store(host(i))?,
                transport: sim.host_transport(host(i))?,
                gate: Semaphore::new(1),
            });
        }
        let mut rng = sim.scenario_rng().derive_chacha("shard-experiment-jitter");
        let mut delays = |max: DurationNs| {
            (0..hosts.len())
                .map(|_| {
                    DurationNs::from_nanos(rng.gen_range_u64(0, max.as_nanos().saturating_add(1)))
                })
                .collect()
        };
        let placement = Arc::new(Placement {
            trial: self.clone(),
            nodes,
            schedule: schedule.clone(),
            observer: observer.clone(),
            fatal: Arc::clone(fatal),
            initial_delay: delays(schedule.initial_jitter_max),
            wake_delay: delays(schedule.wake_jitter_max),
        });
        let initial = Arc::clone(&placement);
        let index = placement.prepare(publisher, roots, None)?;
        sim.block_on(async move { initial.publish(index, &holders, publisher).await })??;
        placement.reconcile(schedule.k_target, true)?;

        let periodic = Arc::clone(&placement);
        let clock = sim.clock();
        let interval = schedule.reconcile_interval;
        sim.spawn_scenario(async move {
            while clock.now().saturating_add(interval).as_nanos() < end_ns {
                clock.sleep(interval).await;
                if let Err(err) = periodic.reconcile(periodic.schedule.k_target, false) {
                    record_fatal(&periodic.fatal, err);
                    return;
                }
            }
        })
        .map_err(|e| RunError::new(e.to_string()))?;
        Ok(placement)
    }
}

impl Placement {
    pub(crate) fn prepare(
        &self,
        editor: usize,
        roots: &[Cid],
        edit: Option<usize>,
    ) -> Result<ShardIndex, RunError> {
        let changes = FnRawObjectLookup(|cid: &Cid| {
            Ok(self.nodes[editor]
                .store
                .get_durable_object(cid)
                .map(|b| b.to_vec()))
        });
        let old = self
            .trial
            .catalog
            .lock()
            .expect("catalog poisoned")
            .editions
            .last()
            .cloned();
        let arm = self.trial.arm;
        let (root, wrappers) = roots
            .split_first()
            .ok_or_else(|| RunError::new("missing data root"))?;
        let mut index = match &old {
            Some(old) => old.advance(root, &changes),
            None => partition_dag(root, &changes, arm.cuts)
                .map(|p| ShardIndex::new(p, arm.index, arm.hint)),
        }
        .map_err(|e| RunError::new(format!("partitioning data root: {e}")))?;
        for outer in wrappers {
            index = index
                .advance(outer, &changes)
                .map_err(|e| RunError::new(format!("partitioning wrapper: {e}")))?;
        }
        if let (Some(old), Some(edit)) = (old, edit) {
            let previous: BTreeSet<_> = old.shard_ids().collect();
            let ns = if arm.implicit {
                CUT
            } else {
                SHARD_RETENTION_NAMESPACE
            };
            let mut targets: Vec<_> = index
                .shard_ids()
                .filter(|id| !previous.contains(id))
                .map(|id| (ns.clone(), id.as_cid().clone()))
                .collect();
            targets.extend(records(&index).map(|r| (r.namespace, r.key.clone())));
            self.observer.require_edit_metadata(edit, targets);
        }
        Ok(index)
    }

    async fn publish(
        &self,
        index: ShardIndex,
        holders: &BTreeSet<usize>,
        editor: usize,
    ) -> Result<(), RunError> {
        let config = self.trial.arm.recovery;
        let edition = config.map(|_| self.observer.latest_edition());
        let boundary = if config.is_some_and(|c| c.boundaries) {
            Boundary::build(
                &self.nodes[editor].host,
                edition.as_ref().expect("recovery edition"),
                &index,
                self.trial.arm.cuts,
            )?
        } else {
            Boundary::default()
        };
        for &i in holders {
            let node = &self.nodes[i];
            let _guard = node
                .gate
                .acquire()
                .await
                .map_err(|e| RunError::new(e.to_string()))?;
            let seed_error = |e: PullError| RunError::new(format!("seeding host-{i}: {e:?}"));
            node.copy_index(&index, None).await.map_err(seed_error)?;
            boundary.seed(&node.host).await?;
            for cut in index.partition().cuts().iter().chain(&boundary.cuts) {
                let id = cut.shard.shard_id();
                if !self
                    .trial
                    .catalog
                    .lock()
                    .expect("catalog poisoned")
                    .holders
                    .get(id)
                    .is_some_and(|set| set.contains(&i))
                {
                    node.copy_cut(cut, self.trial.arm.implicit, None)
                        .await
                        .map_err(seed_error)?;
                }
                if let (Some(config), Some(edition)) = (config, &edition) {
                    let role = if boundary.cuts.iter().any(|c| c.shard.shard_id() == id) {
                        ShardRole::PolicyOrCommitBoundary
                    } else if cut.owned.contains(edition.root_ref.cid())
                        || !cut.shard.descriptor().stop_boundaries().is_empty()
                    {
                        ShardRole::RootOrSpine
                    } else {
                        ShardRole::Archive
                    };
                    if let Some((k, m)) = config.policy.tier(role, self.schedule.k_target).coding {
                        let (cid, record) = node
                            .host
                            .archive_shard(index.edition_root(), id, k, m)
                            .await
                            .map_err(|e| seed_error(e.into()))?;
                        let mut catalog = self.trial.catalog.lock().expect("catalog poisoned");
                        let stripe = catalog
                            .recovery
                            .stripes
                            .entry(id.clone())
                            .or_insert_with(|| Stripe::new(cid.clone(), record));
                        if stripe.cid != cid {
                            return Err(RunError::new("reused shard changed recovery record"));
                        }
                        stripe.metadata.insert(i);
                    }
                }
            }
        }
        let mut catalog = self.trial.catalog.lock().expect("catalog poisoned");
        for id in index
            .shard_ids()
            .chain(boundary.cuts.iter().map(|c| c.shard.shard_id()))
        {
            catalog
                .holders
                .entry(id.clone())
                .or_default()
                .extend(holders);
        }
        catalog
            .indexes
            .insert(index.edition_root().clone(), holders.clone());
        if !boundary.cuts.is_empty() {
            let number = catalog.editions.len();
            catalog.recovery.boundaries.insert(number, boundary.cuts);
        }
        catalog.editions.push(Arc::new(index));
        Ok(())
    }

    pub(crate) async fn committed(
        self: &Arc<Self>,
        editor: usize,
        index: ShardIndex,
    ) -> Result<(), RunError> {
        self.publish(index, &BTreeSet::from([editor]), editor)
            .await?;
        self.reconcile(self.schedule.k_target, false)
    }

    pub(crate) fn departed(
        self: &Arc<Self>,
        wave: usize,
        ids: &[HostId],
        k: usize,
    ) -> Result<(), RunError> {
        {
            let mut catalog = self.trial.catalog.lock().expect("catalog poisoned");
            for id in ids {
                let i = id.as_u64() as usize;
                for hosts in catalog.indexes.values_mut() {
                    hosts.remove(&i);
                }
                for hosts in catalog.holders.values_mut() {
                    hosts.remove(&i);
                }
                for hosts in catalog.pending.values_mut() {
                    hosts.remove(&i);
                }
                catalog.recovery.departed(i);
            }
            if self.trial.arm.recovery.is_some() {
                let snapshot = self.snapshot(&catalog)?;
                catalog.recovery.audit.begin(wave, snapshot, &self.nodes);
            }
        }
        self.reconcile(k, false)
    }

    fn snapshot(&self, catalog: &Catalog) -> Result<Snapshot, RunError> {
        let cuts = catalog
            .editions
            .iter()
            .enumerate()
            .filter(|(n, _)| !catalog.retired.contains(n))
            .flat_map(|(n, idx)| {
                idx.partition()
                    .cuts()
                    .iter()
                    .chain(catalog.recovery.extras(n))
            });
        Snapshot::take(&self.nodes, cuts, &catalog.holders, &catalog.recovery)
    }

    pub(crate) fn checkpoint(&self, wave: Option<usize>) -> Result<(), RunError> {
        if self.trial.arm.recovery.is_some() {
            let mut catalog = self.trial.catalog.lock().expect("catalog poisoned");
            let snapshot = self.snapshot(&catalog)?;
            catalog.recovery.audit.finish(wave, snapshot, &self.nodes)?;
        }
        Ok(())
    }

    pub(crate) fn sleep_changed(&self, i: usize, asleep: bool) {
        if self.trial.arm.recovery.is_some() {
            let mut catalog = self.trial.catalog.lock().expect("catalog poisoned");
            if asleep {
                catalog.recovery.sleeping.insert(i);
            } else {
                catalog.recovery.sleeping.remove(&i);
            }
            let Catalog {
                holders, recovery, ..
            } = &mut *catalog;
            recovery
                .audit
                .sleep_sample(&recovery.sleeping, holders, &recovery.stripes);
        }
    }

    fn plan(&self, k: usize) -> BTreeMap<usize, Vec<Job>> {
        let mut work = BTreeMap::<usize, Vec<Job>>::new();
        let mut catalog = self.trial.catalog.lock().expect("catalog poisoned");
        let mut participants: Vec<_> = self
            .schedule
            .participating_hosts
            .iter()
            .copied()
            .filter(|&i| self.observer.is_host_running(host(i)))
            .collect();
        if participants.is_empty() {
            return work;
        }
        for (edition, index) in catalog.editions.clone().into_iter().enumerate() {
            if catalog.retired.contains(&edition) {
                continue;
            }
            let extras = catalog
                .recovery
                .extras(edition)
                .cloned()
                .collect::<Vec<_>>();
            for cut in index.partition().cuts().iter().chain(&extras) {
                let id = cut.shard.shard_id();
                let mut assigned = catalog.holders[id].clone();
                let stripe = catalog.recovery.stripes.get(id);
                if stripe.is_none() && (assigned.is_empty() || assigned.len() >= k) {
                    continue;
                }
                let full_target = self
                    .trial
                    .arm
                    .recovery
                    .map_or(k, |c| catalog.recovery.full_target(id, c.policy, k));
                if let Some(pending) = catalog.pending.get(id) {
                    assigned.extend(pending);
                }
                let offset = usize::from(cut.implicit.entry_roots()[0].digest()[0]);
                participants.sort_by_key(|&i| {
                    (
                        !self.schedule.volunteer_hosts.contains(&i),
                        (i + offset) % self.nodes.len(),
                    )
                });
                let copies: Vec<_> = participants
                    .iter()
                    .copied()
                    .filter(|i| !assigned.contains(i) && !stripe.is_some_and(|s| s.assigned(*i)))
                    .take(full_target.saturating_sub(assigned.len()))
                    .collect();
                for i in copies {
                    catalog.pending.entry(id.clone()).or_default().insert(i);
                    assigned.insert(i);
                    work.entry(i).or_default().push(Job {
                        edition,
                        cut: Arc::clone(cut),
                        target: Target::Full,
                    });
                }
                if let Some(stripe) = catalog.recovery.stripes.get_mut(id) {
                    for (i, target) in stripe.plan(&participants, &assigned, k) {
                        work.entry(i).or_default().push(Job {
                            edition,
                            cut: Arc::clone(cut),
                            target,
                        });
                    }
                }
            }
        }
        work
    }

    fn reconcile(self: &Arc<Self>, k: usize, initial: bool) -> Result<(), RunError> {
        for (i, jobs) in self.plan(k) {
            let plan = Arc::clone(self);
            let delay = if initial {
                self.initial_delay[i]
            } else {
                self.wake_delay[i]
            };
            self.nodes[i]
                .host
                .tasks()
                .spawn(async move {
                    let node = &plan.nodes[i];
                    node.host.clock().sleep(delay).await;
                    for job in jobs {
                        let result = plan.pull(i, &job).await;
                        let id = job.cut.shard.shard_id();
                        let mut catalog = plan.trial.catalog.lock().expect("catalog poisoned");
                        if job.target == Target::Full {
                            catalog.pending.get_mut(id).expect("planned job").remove(&i);
                        } else {
                            catalog
                                .recovery
                                .stripes
                                .get_mut(id)
                                .expect("planned stripe")
                                .finish(i, job.target, matches!(result, Ok(Some(_))));
                        }
                        match result {
                            Ok(Some(delivered)) => catalog.recovery.audit.delivered(delivered),
                            Ok(None) => {}
                            Err(PullError::Capacity | PullError::Unavailable) => {
                                catalog.failed_pulls += 1
                            }
                            Err(PullError::Invalid(err)) => {
                                record_fatal(&plan.fatal, err);
                                return;
                            }
                        }
                    }
                })
                .map_err(|e| RunError::new(e.to_string()))?;
        }
        Ok(())
    }

    async fn pull(&self, i: usize, job: &Job) -> Result<Option<Delivered>, PullError> {
        let node = &self.nodes[i];
        let _guard = node
            .gate
            .acquire()
            .await
            .map_err(|_| PullError::Unavailable)?;
        let id = job.cut.shard.shard_id();
        let sources = |holders: &BTreeSet<usize>| -> Vec<PeerId> {
            holders
                .iter()
                .copied()
                .filter(|&h| h != i && self.observer.is_host_running(host(h)))
                .map(peer)
                .collect()
        };
        let (index, index_sources, cut_sources, transfer) = {
            let catalog = self.trial.catalog.lock().expect("catalog poisoned");
            if catalog.retired.contains(&job.edition)
                || (job.target == Target::Full && catalog.holders[id].contains(&i))
            {
                return Ok(None);
            }
            let index = &catalog.editions[job.edition];
            let providers = sources(&catalog.holders[id]);
            let transfer = catalog
                .recovery
                .stripes
                .get(id)
                .filter(|_| job.target != Target::Full || providers.is_empty())
                .map(|s| s.transfer(job.target, &catalog.holders[id], &catalog.recovery.sleeping));
            (
                Arc::clone(index),
                sources(&catalog.indexes[index.edition_root()]),
                providers,
                transfer,
            )
        };
        node.copy_index(&index, Some(&index_sources)).await?;
        self.trial
            .catalog
            .lock()
            .expect("catalog poisoned")
            .indexes
            .get_mut(index.edition_root())
            .expect("published index")
            .insert(i);
        let delivered = if let Some(transfer) = transfer {
            transfer.execute(node, index.edition_root()).await?
        } else {
            Delivered {
                object_bytes: node
                    .copy_cut(&job.cut, self.trial.arm.implicit, Some(&cut_sources))
                    .await?,
                ..Delivered::default()
            }
        };
        if job.target == Target::Full {
            self.trial
                .catalog
                .lock()
                .expect("catalog poisoned")
                .holders
                .get_mut(id)
                .expect("published cut")
                .insert(i);
        }
        Ok(Some(delivered))
    }

    pub(crate) fn retire(&self, edition: usize) {
        self.trial
            .catalog
            .lock()
            .expect("catalog poisoned")
            .retired
            .insert(edition);
    }

    pub(crate) fn retained_cids(&self, i: usize) -> BTreeSet<Cid> {
        let catalog = self.trial.catalog.lock().expect("catalog poisoned");
        catalog
            .editions
            .iter()
            .enumerate()
            .filter(|(n, _)| !catalog.retired.contains(n))
            .flat_map(|(n, idx)| {
                idx.partition()
                    .cuts()
                    .iter()
                    .chain(catalog.recovery.extras(n))
            })
            .filter(|cut| catalog.holders[cut.shard.shard_id()].contains(&i))
            .flat_map(|cut| cut.owned.iter().cloned())
            .collect()
    }

    /// Run after ordinary root unpinning. Keep shared pages, retained shard
    /// inventories and overlapping objects needed by any surviving edition.
    pub(crate) async fn collect(&self, i: usize, edition: usize) -> Result<(), RunError> {
        let node = &self.nodes[i];
        let _guard = node
            .gate
            .acquire()
            .await
            .map_err(|e| RunError::new(e.to_string()))?;
        let (old, active, kept, release) = {
            let catalog = self.trial.catalog.lock().expect("catalog poisoned");
            let ids = |n: usize| {
                catalog.editions[n]
                    .shard_ids()
                    .chain(catalog.recovery.extras(n).map(|cut| cut.shard.shard_id()))
                    .cloned()
            };
            let kept: BTreeSet<_> = (0..catalog.editions.len())
                .filter(|n| !catalog.retired.contains(n))
                .flat_map(ids)
                .collect();
            let release: Vec<_> = ids(edition).filter(|id| !kept.contains(id)).collect();
            let active: Vec<_> = catalog
                .editions
                .iter()
                .enumerate()
                .filter(|(n, _)| !catalog.retired.contains(n))
                .map(|(_, idx)| Arc::clone(idx))
                .collect();
            (
                Arc::clone(&catalog.editions[edition]),
                active,
                kept,
                release,
            )
        };
        let store = node.host.store();
        if self.trial.arm.implicit {
            for id in &release {
                store
                    .delete_metadata(&CUT, id.as_canonical_bytes())
                    .await
                    .map_err(|e| RunError::new(e.to_string()))?;
            }
        } else {
            node.host
                .release_shards(&release, &ShardReleaseOptions::new())
                .await
                .map_err(|e| RunError::new(e.to_string()))?;
            if self.trial.arm.recovery.is_some() {
                node.host
                    .release_recovery(std::slice::from_ref(old.edition_root()), &kept)
                    .await
                    .map_err(|e| RunError::new(e.to_string()))?;
            }
        }
        let kept_blocks: BTreeSet<_> = active
            .iter()
            .flat_map(|idx| records(idx))
            .map(|r| (r.namespace, r.key))
            .collect();
        for record in records(&old) {
            if !kept_blocks.contains(&(record.namespace.clone(), record.key)) {
                store
                    .delete_metadata(&record.namespace, record.key.as_canonical_bytes())
                    .await
                    .map_err(|e| RunError::new(e.to_string()))?;
            }
        }
        store
            .flush()
            .await
            .map_err(|e| RunError::new(e.to_string()))?;
        let mut catalog = self.trial.catalog.lock().expect("catalog poisoned");
        for id in release {
            if let Some(stripe) = catalog.recovery.stripes.get_mut(&id) {
                stripe.remove_host(i);
            }
            catalog
                .holders
                .get_mut(&id)
                .expect("published cut")
                .remove(&i);
        }
        catalog
            .indexes
            .get_mut(old.edition_root())
            .expect("published index")
            .remove(&i);
        Ok(())
    }
}
