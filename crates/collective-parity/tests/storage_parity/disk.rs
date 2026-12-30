//! Record a clean execution first. Replay the same ordinal cuts on isolated
//! copies; the oracle chooses old/new by COMMIT, not by what happened to open.

use std::rc::Rc;

use collective_storage::{LocalStore, LocalStoreError as Error, ProtectionError, StoreKeyProvider};
use collective_storage_fs::FsLocalStore;
use collective_storage_fs::parity_harness::{DisposableProvider, Effect, Point, acknowledged};
use serde::{Deserialize, Serialize};

use super::account::{Account, Image, disposable};
use super::scan::{Frame, Recorder, Scanner};
use super::trace::{Trace, Version, Version::*};
use super::{Failure, Result, require};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Action {
    Create,
    Flush,
    Recover,
    Sweep,
}

pub struct Plan {
    pub action: Action,
    pub source: Option<Rc<Image>>,
    pub points: Vec<Point>,
    selected: Version,
}

impl Plan {
    pub fn index(&self, point: Point) -> Result<usize> {
        self.points
            .iter()
            .position(|p| *p == point)
            .ok_or(Failure::Check("missing barrier"))
    }

    fn expected(&self, index: usize) -> Option<Version> {
        let reached = &self.points[..=index];
        match self.action {
            Action::Create if !reached.contains(&Point::AfterRename) => None,
            Action::Flush if !reached.contains(&Point::AfterCommit) => Some(First),
            Action::Sweep if !reached.contains(&Point::AfterCommit) => Some(Released),
            _ => Some(self.selected),
        }
    }

    pub fn setup(
        &self,
        account: &Account,
        keys: &DisposableProvider,
    ) -> Result<DisposableProvider> {
        if let Some(source) = &self.source {
            source.restore(account)?;
            Ok(keys.clone())
        } else {
            Ok(DisposableProvider::default())
        }
    }

    pub async fn recover(
        &self,
        index: usize,
        account: &Account,
        keys: &DisposableProvider,
        trace: &Trace,
    ) -> Result {
        let provisions = keys.attempts().0;
        if let Some(version) = self.expected(index) {
            account.verify(keys, trace, version).await?;
            account.verify(keys, trace, version).await?;
        } else {
            require(
                !account.capture()?.files.contains_key("store/head"),
                "early creation marker",
            )?;
            require(
                matches!(
                    account.open(keys),
                    Err(Error::Io(_) | Error::Protection(ProtectionError::IncompleteCreation))
                ),
                "opened incomplete creation",
            )?;
            if self.points[..=index].contains(&Point::BeforeCreateDirectory) {
                require(
                    keys.verify_uninitialized() == Err(ProtectionError::IncompleteCreation.into())
                        && account.create(keys, trace).err()
                            == Some(ProtectionError::IncompleteCreation.into()),
                    "replaced orphaned provider item",
                )?;
            } else {
                keys.verify_uninitialized()?;
            }
        }
        require(
            keys.attempts().0 == provisions,
            "recovery attempted key creation",
        )
    }
}

pub struct Fixture {
    pub keys: DisposableProvider,
    pub first: Rc<Image>,
    pub edited: Rc<Image>,
    pub plans: Vec<Plan>,
    pub filesystem: &'static str,
}

fn frame(frames: &[Frame], point: Point) -> Result<Rc<Image>> {
    frames
        .iter()
        .find(|f| f.point == point)
        .map(|f| f.image.clone())
        .ok_or(Failure::Check("missing image"))
}

fn points(frames: Vec<Frame>) -> Vec<Point> {
    frames.into_iter().map(|f| f.point).collect()
}

impl Fixture {
    pub async fn record(trace: &Trace, scanner: &mut Scanner) -> Result<Self> {
        let keys = DisposableProvider::default();
        disposable(async |account| {
            let record = Recorder::default();
            let guard = record.start(account, None);
            let store = account.create(&keys, trace)?;
            acknowledged()?;
            drop(guard);
            scanner.add_all(keys.fingerprints()?);
            let mut plans = vec![Plan {
                action: Action::Create,
                source: None,
                selected: Empty,
                points: points(record.finish(scanner)?),
            }];

            let record = Recorder::default();
            let guard = record.start(account, None);
            trace.first(&store).await?;
            let first = Rc::new(account.capture()?);
            store.flush().await?;
            require(
                store.checkpoint()?.revision == 1 && account.capture()?.files == first.files,
                "clean flush rewrote data",
            )?;
            trace.edit(&store).await?;
            drop(guard);
            record.finish(scanner)?;

            let record = Recorder::default();
            let guard = record.start(account, None);
            store.flush().await?;
            acknowledged()?;
            drop(guard);
            let flush = record.finish(scanner)?;
            let edited = frame(&flush, Point::Acknowledged)?;
            // Replay both pending markers; they authorize the same pair of
            // inventories but only one image has a committed WAL.
            for (point, selected) in [(Point::AfterCommit, Edited), (Point::BeforeCommit, First)] {
                let source = frame(&flush, point)?;
                let replay = disposable(async |copy| {
                    source.restore(copy)?;
                    let record = Recorder::default();
                    let guard = record.start(copy, None);
                    let recovered = copy.open(&keys)?;
                    acknowledged()?;
                    drop(guard);
                    trace.verify(&recovered, selected, selected).await?;
                    record.finish(scanner)
                })
                .await?;
                plans.push(Plan {
                    action: Action::Recover,
                    source: Some(source),
                    selected,
                    points: points(replay),
                });
            }
            plans.push(Plan {
                action: Action::Flush,
                source: Some(first.clone()),
                selected: Edited,
                points: points(flush),
            });
            trace.release(&store).await?;
            require(
                store.collect_garbage() == Err(Error::Busy)
                    && store.delete_object(&trace.old).await
                        == Err(Error::Pinned(trace.old.clone())),
                "unflushed release authorized deletion",
            )?;
            store.flush().await?;
            trace.sweep_plan(&store).await?;
            for retained in [&trace.shared, &trace.binding] {
                require(
                    store.delete_object(retained).await == Err(Error::Pinned(retained.clone())),
                    "reachable object deletion",
                )?;
            }
            let released = Rc::new(account.capture()?);
            let record = Recorder::default();
            let guard = record.start(account, None);
            let usage = store.collect_garbage()?;
            acknowledged()?;
            drop(guard);
            let sweep = record.finish(scanner)?;
            require(
                usage == trace.usage(Swept, Swept)?
                    && store.collect_garbage()? == usage
                    && account.capture()?.files["store/data"].len()
                        < released.files["store/data"].len(),
                "GC usage or compaction",
            )?;
            plans.push(Plan {
                action: Action::Sweep,
                source: Some(released),
                selected: Swept,
                points: points(sweep),
            });
            drop(store);
            account.verify(&keys, trace, Swept).await?;
            scanner.scan(&account.capture()?)?;
            let counts = &scanner.counts;
            require(
                counts.wal > 0
                    && counts.switch > 0
                    && counts.replay_wal > 0
                    && counts.reserve > 0
                    && counts.ciphertext_hashes > 0,
                "incomplete pre-cleanup capture",
            )?;
            Ok(Self {
                keys,
                first,
                edited,
                plans,
                filesystem: account.filesystem()?,
            })
        })
        .await
    }
}

/// Arm the cut after opening and staging, not at an incidental barrier
/// with the same name during preparation.
pub async fn prepare(
    action: Action,
    account: &Account,
    keys: &DisposableProvider,
    trace: &Trace,
) -> Result<Option<FsLocalStore>> {
    if !matches!(action, Action::Flush | Action::Sweep) {
        return Ok(None);
    }
    let owner = account.open(keys)?;
    if action == Action::Flush {
        trace.edit(&owner).await?;
    }
    Ok(Some(owner))
}

pub async fn execute(
    action: Action,
    account: &Account,
    keys: &DisposableProvider,
    trace: &Trace,
    owner: &mut Option<FsLocalStore>,
) -> Result<(), Error> {
    match action {
        Action::Create => *owner = Some(account.create(keys, trace)?),
        Action::Recover => *owner = Some(account.open(keys)?),
        Action::Flush => owner.as_ref().expect("prepared flush").flush().await?,
        Action::Sweep => {
            owner.as_ref().expect("prepared sweep").collect_garbage()?;
        }
    }
    acknowledged()
}

pub async fn fenced(store: &FsLocalStore, trace: &Trace) -> Result {
    require(
        store.unpin_object(&trace.old).await == Err(Error::OutcomeUnknown)
            && store.flush().await == Err(Error::OutcomeUnknown)
            && store.collect_garbage() == Err(Error::OutcomeUnknown),
        "uncertain batch was not fenced",
    )
}

pub async fn inject(
    plan: &Plan,
    index: usize,
    effect: Effect,
    fixture: &Fixture,
    trace: &Trace,
    scanner: &mut Scanner,
) -> Result {
    disposable(async |account| {
        let keys = plan.setup(account, &fixture.keys)?;
        let mut owner = prepare(plan.action, account, &keys, trace).await?;
        let record = Recorder::default();
        let guard = record.start(account, Some((index, effect)));
        let outcome = execute(plan.action, account, &keys, trace, &mut owner).await;
        drop(guard);
        if plan.action == Action::Create && keys.attempts().0 > 0 {
            scanner.add_all(keys.fingerprints()?);
        }
        let frames = record.finish(scanner)?;
        require(
            frames
                .iter()
                .take(index + 1)
                .map(|f| f.point)
                .eq(plan.points[..=index].iter().copied()),
            "missed fault cut",
        )?;
        let error = outcome
            .err()
            .ok_or(Failure::Check("acknowledged failed barrier"))?;
        scanner.diagnostic(&error)?;
        let uncertain = match plan.action {
            Action::Create => false,
            Action::Flush | Action::Sweep => index >= plan.index(Point::BeforeMarkerWrite)?,
            Action::Recover => {
                (plan.index(Point::BeforeWalSync)?..plan.index(Point::BeforeRecoveryMarker)?)
                    .contains(&index)
                    || (plan.index(Point::BeforeMarkerWrite)?
                        ..=plan.index(Point::AfterRenameSync)?)
                        .contains(&index)
            }
        };
        if uncertain {
            require(
                error == Error::OutcomeUnknown,
                "ambiguous barrier reported definite outcome",
            )?;
            if let Some(store) = &owner {
                fenced(store, trace).await?;
            }
        } else {
            require(
                matches!(
                    (effect, &error),
                    (Effect::Io, Error::Io(_)) | (Effect::Full, Error::CapacityExceeded { .. })
                ),
                "wrong rollback result",
            )?;
            if let Some(store) = &owner
                && effect == Effect::Full
            {
                store.flush().await?;
                let previous = plan.expected(index).expect("existing store");
                trace.verify(store, previous, previous).await?;
            }
        }
        drop(owner);
        scanner.scan(&account.capture()?)?;
        plan.recover(index, account, &keys, trace).await
    })
    .await
}

pub async fn regression(fixture: &Fixture, trace: &Trace, scanner: &mut Scanner) -> Result {
    let flush = fixture
        .plans
        .iter()
        .find(|p| p.action == Action::Flush)
        .expect("flush plan");
    for (point, effect) in [
        (Point::AfterRows, Effect::Full),
        (Point::AfterCommit, Effect::Io),
    ] {
        inject(flush, flush.index(point)?, effect, fixture, trace, scanner).await?;
    }
    disposable(async |account| {
        fixture.first.restore(account)?;
        let store = account.open(&fixture.keys)?;
        trace.edit(&store).await?;
        drop(store.flush());
        fenced(&store, trace).await?;
        drop(store);
        account.verify(&fixture.keys, trace, First).await
    })
    .await
}
