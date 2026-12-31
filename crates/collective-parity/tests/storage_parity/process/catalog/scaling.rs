//! One byte changes in the same root, regardless of history or folder count.
//! Keep fixture writes, proposal encoding and output outside the timed calls.

use std::cell::RefCell;
use std::fs;
use std::io::{Read, Write};
use std::os::unix::fs::symlink;
use std::os::unix::net::UnixStream;
use std::rc::Rc;
use std::time::{Duration, Instant};

use collective_object::EncodedObject;
use collective_runtime::Semaphore;
use collective_storage::{LocalStore, LocalStoreError};
use collective_storage_fs::parity_harness::{
    DisposableProvider, Effect, Event, Point, engine_version, observe,
};
use collective_storage_fs::{FsLocalStore, Limits};
use collective_working_folder::{Catalog, Directory, Error, SaveMutations, SaveRequest};
use serde::{Deserialize, Serialize};

use super::super::super::trace::public_object;
use super::{
    Account, DISK, EXCLUDED, Failure, Job, Result, Task, Worker, commit, disk_supported,
    disposable, open, private_account, register, require, stage,
};

// Age zero is always today's tree. One leaf is shared across the entire
// folder history; the other changes in each edition, including older ones.
fn tree(folder: u8, age: u8, year: &[u8; 4]) -> Result<[EncodedObject; 3]> {
    let leaf = |id| {
        let mut bytes = vec![0; 16 * 1024];
        bytes[..2].copy_from_slice(&[folder, id]);
        public_object(&[], &bytes)
    };
    let shared = leaf(u8::MAX)?;
    let distinct = leaf(age)?;
    let mut links = [shared.cid().clone(), distinct.cid().clone()];
    links.sort();
    Ok([shared, distinct, public_object(&links, year)?])
}

async fn seed(root: &Account, older: u8, others: u8) -> Result<DisposableProvider> {
    root.dir.create_dir("account")?;
    let account = private_account(root)?;
    let keys = DisposableProvider::default();
    let mut store = keys.create_confirmed(&account.dir, Limits::new(4 << 20, DISK))?;
    for folder in 0..=others {
        let path = root.path.join(format!("folder-{folder}"));
        fs::create_dir(&path)?;
        register(&account, &mut store, Directory::open(&path)?).await?;
        let caller = Directory::open(&path)?;
        let oldest = if folder == 0 { older } else { 1 };
        for age in (0..=oldest).rev() {
            let objects = tree(folder, age, b"1890")?;
            let view = Catalog::open(&account.path, &store).await?;
            let history = view.history(&caller)?;
            let object = commit(objects[2].cid(), history.saved_base().map(|e| &e.commit))?;
            let request = history.propose([age; 16], history.next_number()?, &object)?;
            let changes = Catalog::prepare_save(&account.path, &store, &caller, &request).await?;
            for data in objects {
                store
                    .put_object(data.cid(), data.raw_bytes().into())
                    .await?;
            }
            stage(&store, &object, changes).await?;
            store.flush().await?;
        }
    }
    Ok(keys)
}

fn proposal(
    view: &Catalog,
    caller: &Directory,
) -> Result<(EncodedObject, EncodedObject, SaveRequest)> {
    let history = view.history(caller)?;
    let [_, _, data] = tree(0, 0, b"1891")?;
    let edit = commit(data.cid(), history.saved_base().map(|e| &e.commit))?;
    let request = history.propose([u8::MAX; 16], history.next_number()?, &edit)?;
    Ok((data, edit, request))
}

#[derive(Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Counts {
    objects: usize,
    raw_bytes: usize,
    passes: usize,
    inventory_objects: usize,
    sealed_bytes: usize,
    sql_bytes: usize,
}

#[derive(Clone, Copy, Default, Serialize, Deserialize)]
struct Sample {
    counts: Counts,
    elapsed: Duration,
    gated: Duration,
    inventory: Duration,
}

async fn prepare(
    gate: &Semaphore,
    account: &Account,
    store: &FsLocalStore,
    caller: &Directory,
    request: &SaveRequest,
) -> Result<(SaveMutations, Sample)> {
    measure(
        Some(gate),
        Catalog::prepare_save(&account.path, store, caller, request),
    )
    .await
}

// Start each trial in a new process with no store handle or catalog. A
// second owner at the identical checkpoint exercises the full-read control.
pub(super) async fn trial(
    account: &Account,
    keys: &DisposableProvider,
    mut pipe: UnixStream,
) -> Result {
    let gate = Semaphore::new(1);
    let caller = Directory::current()?;
    let (store, opening) = measure(None, async { open(account, keys) }).await?;
    let (catalog, review) = measure(Some(&gate), Catalog::open(&account.path, &store)).await?;
    let (_, edit, request) = proposal(&catalog, &caller)?;
    let (changes, preparation) = prepare(&gate, account, &store, &caller, &request).await?;
    let checkpoint = store.checkpoint()?;
    drop(store);
    let store = open(account, keys)?;
    require(
        store.checkpoint()? == checkpoint,
        "changed trial checkpoint",
    )?;
    let (full, control) = prepare(&gate, account, &store, &caller, &request).await?;
    require(
        &changes.pin == edit.cid()
            && changes.pin == full.pin
            && changes
                .puts
                .iter()
                .zip(&full.puts)
                .all(|(a, b)| a.namespace == b.namespace && a.key == b.key && a.value == b.value),
        "different save mutations",
    )?;
    let output = serde_json::to_vec(&[opening, review, control, preparation])
        .map_err(|_| Failure::Check("trial output"))?;
    pipe.write_all(&output)?;
    Ok(())
}

async fn measure<T, E>(
    gate: Option<&Semaphore>,
    work: impl Future<Output = Result<T, E>>,
) -> Result<(T, Sample)>
where
    Failure: From<E>,
{
    let sample = Rc::new(RefCell::new(Sample::default()));
    let recorded = sample.clone();
    let _guard = observe(move |event| {
        let mut s = recorded.borrow_mut();
        match event {
            Event::ObjectRead(bytes) => {
                s.counts.objects += 1;
                s.counts.raw_bytes += bytes;
            }
            Event::SqlRead(bytes) => s.counts.sql_bytes += bytes,
            Event::Inventory {
                elapsed,
                objects,
                object_bytes,
            } => {
                s.inventory += elapsed;
                s.counts.passes += 1;
                s.counts.inventory_objects += objects;
                s.counts.sealed_bytes += object_bytes;
            }
            _ => {}
        }
        None
    });
    let start = Instant::now();
    let permit = match gate {
        Some(gate) => Some(
            gate.acquire()
                .await
                .map_err(|_| Failure::Check("closed gate"))?,
        ),
        None => None,
    };
    let held = Instant::now();
    let result = work.await?;
    let gated = if permit.is_some() {
        held.elapsed()
    } else {
        Duration::ZERO
    };
    drop(permit);
    let elapsed = start.elapsed();
    Ok((
        result,
        Sample {
            elapsed,
            gated,
            ..*sample.borrow()
        },
    ))
}

fn report(older: u8, others: u8, phase: &str, trials: &[Sample]) -> Result {
    let counts = trials[0].counts;
    require(
        trials.iter().all(|s| s.counts == counts),
        "read counts varied",
    )?;
    let median = |f: fn(&Sample) -> Duration| {
        let mut times: Vec<_> = trials.iter().map(f).collect();
        times.sort_unstable();
        times[times.len() / 2].as_micros()
    };
    println!(
        "{older} {others} {phase} {} {} {} {} {} {} {} {} {}",
        median(|s| s.elapsed),
        median(|s| s.gated),
        counts.objects,
        counts.raw_bytes,
        counts.passes,
        median(|s| s.inventory),
        counts.inventory_objects,
        counts.sealed_bytes,
        counts.sql_bytes,
    );
    Ok(())
}

#[tokio::test]
#[ignore = "opt-in protected SQLite measurements on a supported local filesystem"]
async fn measure_save_preparation() -> Result {
    println!(
        "SQLite {}; median of five fresh processes",
        engine_version()
    );
    println!(
        "older others phase us gate_us objects raw_B passes inventory_us inventory_objects sealed_object_B sql_B"
    );
    for (older, others) in [(0, 0), (8, 0), (32, 0), (0, 2), (0, 8), (32, 8)] {
        disposable(async |root| {
            let keys = seed(root, older, others).await?;
            let mut samples = [const { Vec::new() }; 4];
            for _ in 0..5 {
                let mut worker = Worker::start(root, &keys, Job::Catalog(Task::Measure))?;
                let mut output = Vec::new();
                (&mut worker.pipe).take(4096).read_to_end(&mut output)?;
                worker.finish(Some(0))?;
                let trial: [Sample; 4] =
                    serde_json::from_slice(&output).map_err(|_| Failure::Check("trial result"))?;
                for (phase, sample) in samples.iter_mut().zip(trial) {
                    phase.push(sample);
                }
            }
            for (phase, trials) in ["store", "catalog", "full", "prepare"]
                .into_iter()
                .zip(samples)
            {
                report(older, others, phase, &trials)?;
            }
            Ok(())
        })
        .await?;
    }
    Ok(())
}

#[tokio::test]
async fn only_the_reviewed_live_generation_skips_the_graph_walk() -> Result {
    if !disk_supported().await? {
        return Ok(());
    }
    disposable(async |root| {
        let keys = seed(root, 1, 1).await?;
        let account = private_account(root)?;
        let caller = Directory::open(&root.path.join("folder-0"))?;
        let gate = Semaphore::new(1);
        let store = open(&account, &keys)?;
        let (view, cold) = measure(Some(&gate), Catalog::open(&account.path, &store)).await?;
        let (data, edit, request) = proposal(&view, &caller)?;
        let (_, warm) = prepare(&gate, &account, &store, &caller, &request).await?;
        // Four distinct commits, roots and changing leaves; two shared leaves.
        require(
            cold.counts.objects == 14
                && warm.counts.objects == 0
                && warm.counts.raw_bytes == 0
                && warm.counts.inventory_objects >= cold.counts.objects
                && warm.counts.sql_bytes < cold.counts.sql_bytes,
            "did not reuse the verified graphs or skipped inventory authentication",
        )?;
        let excluded = root.path.join("folder-1").join(EXCLUDED);
        symlink(&account.path, &excluded)?;
        require(
            matches!(Catalog::prepare_save(&account.path, &store, &caller, &request).await,
                Err(Error::Inaccessible { path, .. }) if path == excluded),
            "reused a location check outside the store",
        )?;
        fs::remove_file(excluded)?;

        store
            .put_object(data.cid(), data.raw_bytes().into())
            .await?;
        require(
            matches!(
                Catalog::prepare_save(&account.path, &store, &caller, &request).await,
                Err(Error::Storage(LocalStoreError::Busy))
            ),
            "accepted an unflushed generation",
        )?;
        store.flush().await?;
        let (_, changed) = prepare(&gate, &account, &store, &caller, &request).await?;
        require(
            changed.counts.objects == cold.counts.objects
                && changed.counts.raw_bytes == cold.counts.raw_bytes,
            "reused verification after an unrelated flush",
        )?;

        let view = Catalog::open(&account.path, &store).await?;
        let (_, _, request) = proposal(&view, &caller)?;
        let checkpoint = store.checkpoint()?;
        drop(store);
        let store = open(&account, &keys)?;
        let (_, reopened) = prepare(&gate, &account, &store, &caller, &request).await?;
        require(
            store.checkpoint()? == checkpoint && reopened.counts.objects == cold.counts.objects,
            "reused verification across owners at the same checkpoint",
        )?;
        let view = Catalog::open(&account.path, &store).await?;
        let (_, _, request) = proposal(&view, &caller)?;
        let (changes, _) = prepare(&gate, &account, &store, &caller, &request).await?;
        stage(&store, &edit, changes).await?;
        let guard = observe(|event| {
            matches!(event, Event::Barrier(Point::AfterCommit)).then_some(Effect::Io)
        });
        let outcome = store.flush().await;
        drop(guard);
        require(
            outcome == Err(LocalStoreError::OutcomeUnknown)
                && matches!(
                    Catalog::prepare_save(&account.path, &store, &caller, &request).await,
                    Err(Error::Storage(LocalStoreError::OutcomeUnknown))
                ),
            "reused verification across the recovery fence",
        )?;
        drop(store);
        let store = open(&account, &keys)?;
        let (recovered, reads) = measure(Some(&gate), Catalog::open(&account.path, &store)).await?;
        require(
            reads.counts.objects == cold.counts.objects + 2
                && recovered
                    .history(&caller)?
                    .outcome(&request)?
                    .is_some_and(|edition| edition.commit == *edit.cid()),
            "confirmed a lost reply without verifying the selected graphs",
        )
    })
    .await
}
