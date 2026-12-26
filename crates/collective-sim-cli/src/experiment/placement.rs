//! Fixed full-copy placement fixture, not a discovery or redundancy proposal.
//! Keep existing copies, stripe deficits by entry CID over the manifest's
//! participants (volunteers first), and count sleeping disks until departure.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use collective_host::{Host, SHARD_RETENTION_NAMESPACE, ShardReleaseOptions};
use collective_object::{Cid, ShardId};
use collective_runtime::{Clock, DeterministicRng, DurationNs, Semaphore};
use collective_sim::{HostId, Simulator};
use collective_storage::shard_index::ShardIndex;
use collective_storage::{FnRawObjectLookup, PartitionCut, partition_dag};
use collective_transport::PeerId;

use super::Trial;
use super::transfer::{Node, PullError};
use super::wire::{CUT, peer, records};
use crate::config::{ReplicationScheduleSpec, ScenarioManifest};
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

struct Job {
    edition: usize,
    cut: Arc<PartitionCut>,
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
        let holders = manifest.dataset.initial_holder_hosts();
        let publisher = manifest.dataset.publisher_hosts()[0];
        let index = placement.prepare(publisher, roots, None)?;
        sim.block_on(async move { initial.publish(index, &holders).await })??;
        placement.reconcile(schedule.k_target, true)?;

        let periodic = Arc::clone(&placement);
        let clock = sim.clock();
        let end = manifest.windows.t_end_ns();
        let interval = schedule.reconcile_interval;
        sim.spawn_scenario(async move {
            while clock.now().saturating_add(interval).as_nanos() < end {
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

    async fn publish(&self, index: ShardIndex, holders: &BTreeSet<usize>) -> Result<(), RunError> {
        for &i in holders {
            let node = &self.nodes[i];
            let _guard = node
                .gate
                .acquire()
                .await
                .map_err(|e| RunError::new(e.to_string()))?;
            let seed_error = |e: PullError| RunError::new(format!("seeding host-{i}: {e:?}"));
            node.copy_index(&index, None).await.map_err(seed_error)?;
            for cut in index.partition().cuts() {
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
            }
        }
        let mut catalog = self.trial.catalog.lock().expect("catalog poisoned");
        for id in index.shard_ids() {
            catalog
                .holders
                .entry(id.clone())
                .or_default()
                .extend(holders);
        }
        catalog
            .indexes
            .insert(index.edition_root().clone(), holders.clone());
        catalog.editions.push(Arc::new(index));
        Ok(())
    }

    pub(crate) async fn committed(
        self: &Arc<Self>,
        editor: usize,
        index: ShardIndex,
    ) -> Result<(), RunError> {
        self.publish(index, &BTreeSet::from([editor])).await?;
        self.reconcile(self.schedule.k_target, false)
    }

    pub(crate) fn departed(self: &Arc<Self>, ids: &[HostId], k: usize) -> Result<(), RunError> {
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
            }
        }
        self.reconcile(k, false)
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
            for cut in index.partition().cuts() {
                let id = cut.shard.shard_id();
                let mut assigned = catalog.holders[id].clone();
                if assigned.is_empty() || assigned.len() >= k {
                    continue;
                }
                let pending = catalog.pending.entry(id.clone()).or_default();
                assigned.extend(pending.iter().copied());
                let offset = usize::from(cut.implicit.entry_roots()[0].digest()[0]);
                participants.sort_by_key(|&i| {
                    (
                        !self.schedule.volunteer_hosts.contains(&i),
                        (i + offset) % self.nodes.len(),
                    )
                });
                for &i in participants
                    .iter()
                    .filter(|i| !assigned.contains(i))
                    .take(k.saturating_sub(assigned.len()))
                {
                    pending.insert(i);
                    work.entry(i).or_default().push(Job {
                        edition,
                        cut: Arc::clone(cut),
                    });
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
                        catalog.pending.get_mut(id).expect("planned job").remove(&i);
                        match result {
                            Ok(()) => {}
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

    async fn pull(&self, i: usize, job: &Job) -> Result<(), PullError> {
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
        let (index, index_sources, cut_sources) = {
            let catalog = self.trial.catalog.lock().expect("catalog poisoned");
            if catalog.retired.contains(&job.edition) || catalog.holders[id].contains(&i) {
                return Ok(());
            }
            let index = &catalog.editions[job.edition];
            (
                Arc::clone(index),
                sources(&catalog.indexes[index.edition_root()]),
                sources(&catalog.holders[id]),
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
        node.copy_cut(&job.cut, self.trial.arm.implicit, Some(&cut_sources))
            .await?;
        self.trial
            .catalog
            .lock()
            .expect("catalog poisoned")
            .holders
            .get_mut(id)
            .expect("published cut")
            .insert(i);
        Ok(())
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
            .flat_map(|(_, idx)| idx.partition().cuts())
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
        let (old, active) = {
            let catalog = self.trial.catalog.lock().expect("catalog poisoned");
            let active: Vec<_> = catalog
                .editions
                .iter()
                .enumerate()
                .filter(|(n, _)| !catalog.retired.contains(n))
                .map(|(_, idx)| Arc::clone(idx))
                .collect();
            (Arc::clone(&catalog.editions[edition]), active)
        };
        let kept: BTreeSet<&ShardId> = active.iter().flat_map(|idx| idx.shard_ids()).collect();
        let release: Vec<_> = old
            .shard_ids()
            .filter(|id| !kept.contains(id))
            .cloned()
            .collect();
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
