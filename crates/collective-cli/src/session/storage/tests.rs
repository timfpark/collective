//! No login, vault, durable account or provider selector in a test process.
//! The memory crash model owns the scripted item; locks and IPC are real.

mod creating;
mod publishing;
mod saving;

use std::collections::VecDeque;
use std::fs::{self, File};
use std::os::unix::fs::{MetadataExt, symlink};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use collective_object::FormatPolicy;
use collective_storage::protection::scripted::{KeyAccess, ScriptedEntropy, ScriptedKeyProvider};
use collective_storage::{
    CheckpointId, LocalStoreError, MetadataNamespace, ProtectedMemoryStore, ProtectionCut,
    ProtectionError, RecoveryOutcome, StoreIdentity, StoreKeyProvider, StoreProtection,
};
use collective_storage_fs::{PrivateDirectory, PrivateLocation};
use tokio::sync::oneshot;
use tokio::time::timeout;

use super::owner::{AccountStoreBackend, Handle, Opened, Work};
use super::*;
use crate::control::{self, Lease, PrivateDir};
use crate::session::{Operation, Preview, Selection, Sessions};

const WAIT: Duration = Duration::from_secs(10);
const GIB: u64 = 1 << 30;
const MIB: u64 = 1 << 20;

#[test]
fn restore_inherits_each_unspecified_limit_and_validates_the_result() {
    use collective_storage_fs::Limits;
    let limits = |args: &[&str]| {
        let parsed = Command::parse(
            ["restore", "archive", "--key-fd", "4", "--store-dir", "/new"]
                .into_iter()
                .chain(args.iter().copied())
                .map(Into::into),
        )
        .unwrap();
        let Intent::Offline(args::Offline::Restore(_, options)) = parsed.intent else {
            panic!("not a restore")
        };
        options
            .limits(Limits::new(20 * MIB, 40 * MIB))
            .map(|v| (v.logical, v.disk))
    };
    assert_eq!(limits(&[]), Ok((20 * MIB, 40 * MIB)));
    assert_eq!(
        limits(&["--logical-limit", "16MiB"]),
        Ok((16 * MIB, 40 * MIB))
    );
    assert_eq!(limits(&["--disk-limit", "32MiB"]), Ok((20 * MIB, 32 * MIB)));
    assert_eq!(limits(&["--disk-limit", "8MiB"]), Err(Failure::Limits));
}

#[tokio::test]
async fn local_confirmation_defaults_to_no_and_cannot_stand_in_for_vault_persistence() {
    for (answer, vault, expected) in [
        ("", "", Err(Failure::RecoveryDeclined)),
        ("yes", "no", Err(Failure::Cancelled)),
        ("y", "y", Ok("approved".to_owned())),
    ] {
        let mut tty = Screen {
            input: [answer.to_owned(), vault.to_owned()].into(),
            ..Screen::default()
        };
        let account = Account::default();
        let result = account
            .offline(&mut tty, |work| {
                work.review_recovery("Restore? [y/N] ".into())?;
                if !work.confirmation()(VaultQuestion::Created) {
                    return Err(Failure::Cancelled);
                }
                Ok("approved".into())
            })
            .await
            .unwrap();
        assert_eq!(result, expected);
        assert_eq!(
            tty.text.contains("reopen the saved vault"),
            !answer.is_empty()
        );
    }
}

#[test]
fn limits_are_checked_before_review_including_the_derived_disk_budget() {
    let limits = |args: &[&str]| {
        let Intent::Init(setup) = Command::parse(
            std::iter::once("init".into()).chain(args.iter().copied().map(Into::into)),
        )
        .ok()?
        .intent
        else {
            return None;
        };
        Some((setup.limits.logical, setup.limits.disk))
    };
    assert_eq!(limits(&[]), Some((GIB, 6 * GIB)));
    assert_eq!(
        limits(&["--logical-limit", "512MiB"]),
        Some((512 * MIB, 3 * GIB))
    );
    assert_eq!(limits(&["--logical-limit", "1"]), Some((1, 4 * MIB)));
    assert_eq!(limits(&["--disk-limit", "1GiB"]), Some((GIB, GIB)));
    assert_eq!(
        limits(&["--logical-limit", "4MiB", "--disk-limit", "4194304"]),
        Some((4 * MIB, 4 * MIB))
    );
    assert_eq!(
        limits(&["--logical-limit", "1", "--disk-limit", "4194303"]),
        None
    );
    assert_eq!(
        limits(&["--logical-limit", "4194305", "--disk-limit", "4MiB"]),
        None
    );
    assert_eq!(limits(&["--logical-limit", &u64::MAX.to_string()]), None);
    assert_eq!(limits(&["--disk-limit", "1023MiB"]), None);
    assert_eq!(
        limits(&["--logical-limit", "0", "--disk-limit", "6GiB"]),
        None
    );
}

type Confirm = dyn Fn(VaultQuestion) -> bool + Send + Sync;

struct Vault {
    keys: ScriptedKeyProvider,
    confirm: Mutex<Option<Box<Confirm>>>,
}

impl Vault {
    fn ask(&self, change: VaultQuestion) -> Result<(), LocalStoreError> {
        let guard = self.confirm.lock().unwrap();
        let confirm = guard.as_ref().expect("unconfirmed vault change");
        if !confirm(change) {
            return Err(ProtectionError::Cancelled.into());
        }
        Ok(())
    }

    fn interactive<T>(&self, work: &Work, operation: impl FnOnce() -> T) -> T {
        *self.confirm.lock().unwrap() = Some(Box::new(work.confirmation()));
        let result = operation();
        self.confirm.lock().unwrap().take();
        result
    }
}

impl StoreKeyProvider for Vault {
    fn verify_uninitialized(&self) -> Result<(), LocalStoreError> {
        self.keys.verify_uninitialized()
    }

    fn provision(
        &self,
        previous: Option<StoreIdentity>,
    ) -> Result<Box<dyn StoreProtection>, LocalStoreError> {
        let item = self.keys.provision(previous)?;
        self.ask(VaultQuestion::Created)?;
        Ok(item)
    }

    fn unlock(&self, id: StoreIdentity) -> Result<Box<dyn StoreProtection>, LocalStoreError> {
        self.keys.unlock(id)
    }

    fn retire(&self, id: StoreIdentity) -> Result<(), LocalStoreError> {
        self.keys.retire(id)?;
        self.ask(VaultQuestion::Deleted)
    }
}

struct Fixture {
    base: PathBuf,
    anchor: Option<PrivateDirectory>,
    vault: Arc<Vault>,
    memory: Arc<ProtectedMemoryStore>,
    signers: Arc<publishing::Signers>,
    saves: Arc<Mutex<saving::Probe>>,
    opens: AtomicUsize,
    interactive: AtomicBool,
}

impl Fixture {
    fn new(dir: &PrivateDir) -> Arc<Self> {
        let base = dir.0.clone();
        let anchor = match PrivateDirectory::anchor(&base, &File::open(&base).unwrap()) {
            Ok(dir) => Some(dir),
            #[cfg(target_os = "linux")]
            Err(e) if e.kind() == io::ErrorKind::Unsupported => None,
            Err(e) => panic!("private fixture: {e}"),
        };
        let vault = Arc::new(Vault {
            keys: ScriptedKeyProvider::new(ScriptedEntropy::new(42)),
            confirm: Mutex::default(),
        });
        let memory =
            ProtectedMemoryStore::with_policy(GIB, vault.clone(), FormatPolicy::DurableOnly);
        Arc::new(Self {
            base,
            anchor,
            vault,
            memory: Arc::new(memory),
            signers: Arc::default(),
            saves: Arc::default(),
            opens: AtomicUsize::default(),
            interactive: AtomicBool::default(),
        })
    }

    fn account(self: &Arc<Self>) -> Account {
        Account::new(self.clone())
    }

    fn command(&self, action: &str) -> Command {
        self.command_at(action, "account")
    }

    fn command_at(&self, action: &str, directory: &str) -> Command {
        let mut args = vec![
            action.into(),
            "--store-dir".into(),
            self.base.join(directory).into_os_string(),
        ];
        if action == "status" {
            args.push("--non-interactive".into());
        }
        #[cfg(target_os = "linux")]
        args.extend([
            "--enrollment-file".into(),
            self.base.join("config/enrollment").into_os_string(),
        ]);
        Command::parse(args.into_iter()).unwrap()
    }

    async fn run(
        self: &Arc<Self>,
        action: &str,
        screen: &mut Screen,
    ) -> Result<(Report, bool), Error> {
        perform(
            &self.base.join("c"),
            self.command(action),
            screen,
            self.account(),
            &mut Interrupt::install()?,
        )
        .await
    }

    fn locked(&self) -> bool {
        let mut lease = control::directory(&self.base.join("account"), false)
            .unwrap()
            .unwrap();
        !lease.try_lock().unwrap()
    }
}

struct MemoryHandle {
    memory: Arc<ProtectedMemoryStore>,
    local: Arc<dyn collective_storage::LocalStore>,
    vault: Arc<Vault>,
    signers: Arc<publishing::Signers>,
    saves: Arc<Mutex<saving::Probe>>,
    store_id: [u8; 16],
    _lock: Lease,
}

impl Drop for MemoryHandle {
    fn drop(&mut self) {
        self.memory.simulate_crash();
    }
}

impl Handle for MemoryHandle {
    fn store_id(&self) -> Result<[u8; 16], Failure> {
        Ok(self.store_id)
    }

    fn local(&self) -> &dyn collective_storage::LocalStore {
        self.local.as_ref()
    }

    fn preflight(&self, puts: &[collective_storage::StoreRecord]) -> Result<(), Failure> {
        self.saves.lock().unwrap().preflight(puts)
    }

    fn staged(&self, key: &collective_storage::RecordKey) -> Result<(), Failure> {
        self.saves.lock().unwrap().staged(key)
    }

    fn publisher(
        &self,
        job: &Job,
        request: &publisher::Request,
        work: &Work,
    ) -> Result<publisher::Status, Failure> {
        tokio::runtime::Handle::current().block_on(self.publisher_operation(
            &job.target,
            request,
            work,
        ))
    }

    fn verify(&self, _: &Target) -> Outcome {
        tokio::runtime::Handle::current().block_on(self.memory.store().storage_usage())?;
        Ok(Report::Verified)
    }

    fn rotate(&self, _: &Job, work: &Work) -> Outcome {
        self.vault.interactive(work, || self.memory.rotate())?;
        Ok(Report::Rotated)
    }

    fn retire(self: Box<Self>, job: &Job, work: &Work) -> Result<(), Failure> {
        let RecoveryOutcome::Selected(id) = self.memory.recover()? else {
            return Err(Failure::Missing);
        };
        self.vault
            .interactive(work, || self.vault.retire(id.identity))?;
        fs::remove_dir(job.target.account.join("store")).unwrap();
        Ok(())
    }
}

impl AccountStoreBackend for Fixture {
    fn inspect(&self, path: &Path) -> io::Result<PrivateLocation> {
        self.anchor
            .as_ref()
            .ok_or(io::ErrorKind::Unsupported)?
            .inspect_descendant(path)
    }

    fn open(&self, job: &Job, work: &Work) -> Result<Opened, Failure> {
        self.opens.fetch_add(1, Ordering::SeqCst);
        self.interactive
            .store(job.action.interactive(true), Ordering::SeqCst);
        let create = matches!(job.action, Action::Prepare(_));
        let Some(mut lock) = control::directory(&job.target.account, create).unwrap() else {
            self.vault.verify_uninitialized()?;
            return Ok(Opened::Absent);
        };
        if !lock.try_lock().unwrap() {
            return Err(Failure::Busy);
        }
        let checkpoint = if create {
            self.vault.verify_uninitialized()?;
            let checkpoint = self.vault.interactive(work, || self.memory.create())?;
            control::directory(&job.target.account.join("store"), true)
                .unwrap()
                .unwrap();
            checkpoint
        } else {
            let RecoveryOutcome::Selected(checkpoint) = self.memory.recover()? else {
                return Ok(Opened::Absent);
            };
            checkpoint
        };
        Ok(Opened::Ready(Box::new(MemoryHandle {
            memory: self.memory.clone(),
            local: self.memory.store(),
            vault: self.vault.clone(),
            signers: self.signers.clone(),
            saves: self.saves.clone(),
            store_id: checkpoint.identity.store,
            _lock: lock,
        })))
    }
}

#[derive(Default)]
struct Screen {
    input: VecDeque<String>,
    text: String,
    pause: Option<oneshot::Sender<()>>,
    ticket: Option<save::Ticket>,
}

impl Screen {
    fn answers(input: &[&str]) -> Self {
        Self {
            input: input.iter().copied().map(String::from).collect(),
            ..Self::default()
        }
    }

    fn setup(answer: &str, saved: &str) -> Self {
        let mut screen = Self::default();
        #[cfg(target_os = "linux")]
        screen.input.extend(enrollment_answers());
        screen.input.extend([answer.into(), saved.into()]);
        screen
    }
}

impl Terminal for Screen {
    fn approved_save(&mut self, ticket: save::Ticket) {
        assert!(self.ticket.replace(ticket).is_none());
    }

    async fn ask(&mut self, message: &str) -> Result<String, Error> {
        self.text.push_str(message);
        if message.contains("reopen the saved vault")
            && let Some(ready) = self.pause.take()
        {
            ready.send(()).unwrap();
            return std::future::pending().await;
        }
        Ok(self.input.pop_front().expect("unexpected question"))
    }
}

fn enrollment_answers() -> [String; 3] {
    [
        "/usr/bin/keepassxc".into(),
        "/org/freedesktop/secrets/collection/c1".into(),
        "Local".into(),
    ]
}

#[tokio::test]
async fn standalone_review_decline_retry_and_reopen_are_separate_from_the_preview() {
    let dir = PrivateDir::new();
    let fixture = Fixture::new(&dir);
    let mut screen = Screen::setup("", "");
    let decline = fixture.run("init", &mut screen).await;
    if fixture.anchor.is_none() {
        assert!(matches!(decline, Err(Error::Storage(Failure::Location))));
        return;
    }
    assert!(matches!(decline, Err(Error::Storage(Failure::Declined))));
    for part in [
        "Standalone",
        "account/store",
        "1 GiB",
        "6 GiB",
        "Lose the key",
        "[y/N]",
    ] {
        assert!(screen.text.contains(part));
    }
    assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 0);
    assert_eq!(fixture.opens.load(Ordering::SeqCst), 0);
    fixture.vault.verify_uninitialized().unwrap();
    let (absent, hosted) = fixture.run("status", &mut Screen::default()).await.unwrap();
    let (mut out, mut err) = (Vec::new(), Vec::new());
    write_report(absent, hosted, &mut out, &mut err).unwrap();
    assert_eq!(out, b"Account store: not initialized.\n");
    assert!(err.is_empty() && !dir.0.join("account").exists());
    assert!(!fixture.interactive.load(Ordering::SeqCst));
    let (ready, hosted) = fixture
        .run("init", &mut Screen::setup("yes", "y"))
        .await
        .unwrap();
    out.clear();
    write_report(ready, hosted, &mut out, &mut err).unwrap();
    assert!(out.is_empty());
    assert_eq!(err, b"Account store ready. No folder registered yet.\n");
    assert!(!fixture.locked());
    assert!(fixture.memory.store().storage_usage().await.is_err());
    let mut screen = Screen::default();
    assert!(matches!(
        fixture.run("init", &mut screen).await,
        Err(Error::Storage(Failure::Already))
    ));
    assert!(screen.text.is_empty());
    let (verified, hosted) = fixture.run("status", &mut screen).await.unwrap();
    err.clear();
    write_report(verified, hosted, &mut out, &mut err).unwrap();
    assert_eq!(
        out,
        b"Account store: verified. Standalone check finished.\n"
    );
    assert!(err.is_empty() && !fixture.locked());
    assert!(!dir.0.join("c/storage/control.sock").exists());
}

#[tokio::test]
async fn upgraded_owners_reopen_the_original_generation_and_inventory_after_access_loss() {
    let dir = PrivateDir::new();
    let fixture = Fixture::new(&dir);
    // Model the prior installation's flushed account, not a second empty setup.
    let account = dir.0.join("account");
    let mut lock = control::directory(&account, true).unwrap().unwrap();
    assert!(lock.try_lock().unwrap());
    *fixture.vault.confirm.lock().unwrap() = Some(Box::new(|_| true));
    let first = fixture.memory.create().unwrap();
    fs::create_dir(account.join("store")).unwrap();
    let store = fixture.memory.store();
    let catalog = MetadataNamespace::from_static("catalog");
    store
        .put_metadata(&catalog, b"tip", Arc::from(&b"prior edition"[..]))
        .await
        .unwrap();
    store.flush().await.unwrap();
    fixture.memory.simulate_crash();
    drop(lock);

    let mut screen = Screen::default();
    for (access, failure) in [
        (KeyAccess::Locked, Failure::Locked),
        (KeyAccess::Unavailable, Failure::Unavailable),
        (KeyAccess::Missing, Failure::Missing),
        (KeyAccess::Wrong, Failure::Mismatch),
    ] {
        fixture.vault.keys.set_access(access);
        assert!(matches!(
            fixture.run("status", &mut screen).await,
            Err(Error::Storage(reason)) if reason == failure
        ));
        assert!(!fixture.locked());
        fixture.vault.keys.set_access(KeyAccess::Unlocked);
        assert_eq!(
            fixture.run("status", &mut screen).await.unwrap(),
            (Report::Verified, false)
        );
        assert!(!fixture.locked() && store.storage_usage().await.is_err());
        assert_eq!(
            fixture.memory.recover().unwrap(),
            RecoveryOutcome::Selected(CheckpointId {
                revision: 1,
                ..first
            })
        );
        assert_eq!(
            store
                .get_metadata(&catalog, b"tip")
                .await
                .unwrap()
                .as_deref(),
            Some(&b"prior edition"[..])
        );
        fixture.memory.simulate_crash();
    }
    assert!(screen.text.is_empty());
}

async fn host(root: &Path, account: Account) {
    let Selection::Own(server, owner, _) =
        registry::select(root, &Operation::Start(Owner::Host, &[]), false)
            .await
            .unwrap()
    else {
        panic!("no host slot")
    };
    let mut sessions = Sessions::new(owner, Preview, false).unwrap();
    sessions.storage = account;
    let stop = server
        .serve(async |request| sessions.handle(root, request).await)
        .await
        .unwrap();
    sessions.shutdown().await.unwrap();
    server.close().unwrap();
    stop.acknowledge().await.unwrap();
}

async fn status(root: &Path) -> super::super::Status {
    let Selection::Status(status) = registry::select(root, &Operation::Status, false)
        .await
        .unwrap()
    else {
        panic!("no status")
    };
    status
}

async fn stop(root: &Path) {
    registry::select(
        root,
        &Operation::Stop {
            recover_stale: false,
        },
        false,
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn host_forwards_both_questions_and_rechecks_every_operation_without_replaying() {
    let dir = PrivateDir::new();
    let root = dir.0.join("c");
    let service = Fixture::new(&dir);
    let client = Fixture::new(&dir);
    let commands = async {
        let idle = status(&root).await;
        assert!(idle.host && !idle.storage);
        assert_eq!(service.opens.load(Ordering::SeqCst), 0);
        assert_eq!(
            client.run("status", &mut Screen::default()).await.unwrap(),
            (Report::Absent, true)
        );
        assert!(!service.interactive.load(Ordering::SeqCst));
        if client.anchor.is_none() {
            stop(&root).await;
            return;
        }
        assert!(matches!(
            client.run("init", &mut Screen::setup("no", "")).await,
            Err(Error::Storage(Failure::Declined))
        ));
        assert!(!dir.0.join("account").exists());
        service.vault.verify_uninitialized().unwrap();
        let mut screen = Screen::setup("y", "yes");
        assert_eq!(
            client.run("init", &mut screen).await.unwrap(),
            (Report::Prepared, true)
        );
        assert!(
            screen.text.contains("Foreground host")
                && screen.text.contains("reopen the saved vault")
        );
        assert!(status(&root).await.storage && service.locked());
        let conflict = client.command_at("status", "other");
        let result = perform(
            &root,
            conflict,
            &mut Screen::default(),
            client.account(),
            &mut Interrupt::install().unwrap(),
        )
        .await;
        assert!(matches!(result, Err(Error::Storage(Failure::Busy))));
        assert!(!dir.0.join("other").exists());
        let mut silent = Screen::default();
        assert_eq!(
            client.run("status", &mut silent).await.unwrap(),
            (Report::Verified, true)
        );
        assert_eq!(service.opens.load(Ordering::SeqCst), 2);
        for (access, reason) in [
            (KeyAccess::Locked, Failure::Locked),
            (KeyAccess::Denied, Failure::Denied),
            (KeyAccess::Unavailable, Failure::Unavailable),
            (KeyAccess::Missing, Failure::Missing),
            (KeyAccess::Wrong, Failure::Mismatch),
        ] {
            service
                .vault
                .keys
                .script_rechecks([KeyAccess::Unlocked, access]);
            assert!(
                matches!(client.run("status", &mut silent).await, Err(Error::Storage(error)) if error == reason)
            );
            assert!(!service.locked() && !status(&root).await.storage);
            service.vault.keys.set_access(KeyAccess::Unlocked);
            assert!(service.memory.store().storage_usage().await.is_err());
            assert_eq!(
                client.run("status", &mut silent).await.unwrap(),
                (Report::Verified, true)
            );
        }
        assert_eq!(client.opens.load(Ordering::SeqCst), 0);
        assert!(silent.text.is_empty());
        stop(&root).await;
        assert!(!service.locked());
        assert!(service.memory.store().storage_usage().await.is_err());
    };
    timeout(WAIT, async {
        tokio::join!(biased; host(&root, service.account()), commands);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn standalone_changes_need_separate_consent_bound_to_the_reviewed_store() {
    let dir = PrivateDir::new();
    let fixture = Fixture::new(&dir);
    if fixture.anchor.is_none() {
        return;
    }
    fixture
        .run("init", &mut Screen::setup("y", "yes"))
        .await
        .unwrap();
    let original = fixture.memory.recover().unwrap();
    fixture.memory.simulate_crash();
    let opens = fixture.opens.load(Ordering::SeqCst);
    for (action, notice) in [
        ("rotate", "second protected copy"),
        ("retire", "Permanent loss"),
    ] {
        let mut screen = Screen::answers(&[""]);
        assert!(matches!(
            fixture.run(action, &mut screen).await,
            Err(Error::Storage(Failure::ChangeDeclined))
        ));
        for expected in ["Standalone", "account/store", notice, "[y/N]"] {
            assert!(screen.text.contains(expected));
        }
        assert_eq!(fixture.opens.load(Ordering::SeqCst), opens);
        assert_eq!(fixture.memory.recover().unwrap(), original);
        fixture.memory.simulate_crash();
    }
    let mut screen = Screen::answers(&["yes", "y", "yes"]);
    let (report, hosted) = fixture.run("rotate", &mut screen).await.unwrap();
    assert_eq!((report, hosted), (Report::Rotated, false));
    assert_eq!(screen.text.matches("reopen the saved vault").count(), 2);
    assert!(screen.input.is_empty() && !fixture.locked());
    let (mut out, mut err) = (Vec::new(), Vec::new());
    write_report(report, hosted, &mut out, &mut err).unwrap();
    assert!(out.is_empty() && String::from_utf8(err).unwrap().contains("key rotated"));
    let rotated = fixture.memory.recover().unwrap();
    assert_ne!(rotated, original);
    fixture.memory.simulate_crash();

    let mut screen = Screen::answers(&["y"]);
    let (job, _) = review(
        &dir.0.join("c"),
        fixture.command("retire"),
        fixture.as_ref(),
        &mut screen,
    )
    .await
    .unwrap();
    let path = dir.0.join("account/store");
    fs::rename(&path, dir.0.join("account/previous")).unwrap();
    control::directory(&path, true).unwrap().unwrap();
    let account = fixture.account();
    assert_eq!(
        account.execute(job, &mut screen).await.unwrap(),
        Err(Failure::Changed)
    );
    assert_eq!(fixture.memory.recover().unwrap(), rotated);
    fixture.memory.simulate_crash();
}

#[tokio::test]
async fn host_relays_both_vault_steps_and_retires_only_the_confirmed_store_slot() {
    let dir = PrivateDir::new();
    let root = dir.0.join("c");
    let service = Fixture::new(&dir);
    let client = Fixture::new(&dir);
    if client.anchor.is_none() {
        return;
    }
    let commands = async {
        client
            .run("init", &mut Screen::setup("y", "y"))
            .await
            .unwrap();
        assert!(service.locked());
        let mut screen = Screen::answers(&["y", "yes", "y"]);
        assert_eq!(
            client.run("rotate", &mut screen).await.unwrap(),
            (Report::Rotated, true)
        );
        let (creation, removal) = screen
            .text
            .split_once("Confirm storage key removal")
            .unwrap();
        assert!(creation.contains("Foreground host") && creation.contains("New storage key added"));
        assert!(removal.contains("reopen the saved vault"));
        assert!(screen.input.is_empty() && service.locked());
        assert!(matches!(
            client.run("retire", &mut Screen::answers(&["no"])).await,
            Err(Error::Storage(Failure::ChangeDeclined))
        ));
        assert!(service.locked() && status(&root).await.storage);
        assert_eq!(
            client.run("status", &mut Screen::default()).await.unwrap(),
            (Report::Verified, true)
        );
        let mut loss = Screen::answers(&["yes", "y"]);
        let (report, hosted) = client.run("retire", &mut loss).await.unwrap();
        assert_eq!((report, hosted), (Report::Retired, true));
        assert!(loss.text.contains("Permanent loss") && loss.input.is_empty());
        assert_eq!(loss.text.matches("reopen the saved vault").count(), 1);
        let (mut out, mut err) = (Vec::new(), Vec::new());
        write_report(report, hosted, &mut out, &mut err).unwrap();
        assert!(out.is_empty() && String::from_utf8(err).unwrap().contains("not guaranteed"));
        let idle = status(&root).await;
        assert!(idle.host && !idle.storage && !service.locked());
        assert!(!dir.0.join("account/store").exists());
        assert_eq!(client.opens.load(Ordering::SeqCst), 0);
        service.vault.verify_uninitialized().unwrap();
        stop(&root).await;
    };
    timeout(WAIT, async {
        tokio::join!(biased; host(&root, service.account()), commands);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn declining_the_second_vault_step_is_not_a_rotation_receipt_or_a_standalone_retry() {
    let dir = PrivateDir::new();
    let root = dir.0.join("c");
    let service = Fixture::new(&dir);
    let client = Fixture::new(&dir);
    if client.anchor.is_none() {
        return;
    }
    let commands = async {
        client
            .run("init", &mut Screen::setup("y", "y"))
            .await
            .unwrap();
        let mut screen = Screen::answers(&["yes", "yes", ""]);
        let Err(Error::StorageChange(Failure::Cancelled, guidance)) =
            client.run("rotate", &mut screen).await
        else {
            panic!("expected incomplete rotation");
        };
        assert!(guidance.contains("cleanup only"));
        assert_eq!(screen.text.matches("reopen the saved vault").count(), 2);
        assert_eq!(client.opens.load(Ordering::SeqCst), 0);
        assert!(!service.locked() && status(&root).await.host);
        stop(&root).await;
    };
    timeout(WAIT, async {
        tokio::join!(biased; host(&root, service.account()), commands);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_disconnected_vault_question_releases_the_host_lock_without_replacing_the_item() {
    let dir = PrivateDir::new();
    let root = dir.0.join("c");
    let service = Fixture::new(&dir);
    let client = Fixture::new(&dir);
    if client.anchor.is_none() {
        return;
    }
    let commands = async {
        let (pause, ready) = oneshot::channel();
        let mut screen = Screen::setup("y", "");
        screen.pause = Some(pause);
        tokio::select! {
            _ = client.run("init", &mut screen) => panic!("setup finished without confirmation"),
            () = async {
                ready.await.unwrap();
                assert!(service.locked() && status(&root).await.storage);
                assert!(matches!(
                    client.run("status", &mut Screen::default()).await,
                    Err(Error::Storage(Failure::Busy))
                ));
            } => {}
        }
        while status(&root).await.storage {
            tokio::task::yield_now().await;
        }
        assert!(!service.locked());
        assert!(matches!(
            client.run("status", &mut Screen::default()).await,
            Err(Error::Storage(Failure::Missing))
        ));
        assert_eq!(client.opens.load(Ordering::SeqCst), 0);
        stop(&root).await;
    };
    timeout(WAIT, async {
        tokio::join!(biased; host(&root, service.account()), commands);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_real_lock_without_a_registry_slot_is_still_busy_and_not_an_unlock_attempt() {
    let dir = PrivateDir::new();
    let fixture = Fixture::new(&dir);
    let mut lock = control::directory(&dir.0.join("account"), true)
        .unwrap()
        .unwrap();
    assert!(lock.try_lock().unwrap());
    fixture.vault.keys.set_access(KeyAccess::Denied);
    let check = || async { fixture.run("status", &mut Screen::default()).await };
    assert!(matches!(check().await, Err(Error::Storage(Failure::Busy))));
    assert!(fixture.locked());
    drop(lock);
    assert!(matches!(
        check().await,
        Err(Error::Storage(Failure::Denied))
    ));
    assert!(!fixture.locked());
    assert_eq!(fs::read_dir(dir.0.join("account")).unwrap().count(), 0);
}

#[tokio::test]
async fn standalone_slot_is_visible_and_excludes_host_startup_until_work_drains() {
    for interrupt in [true, false] {
        let dir = PrivateDir::new();
        let root = dir.0.join("c");
        let fixture = Fixture::new(&dir);
        if fixture.anchor.is_none() {
            return;
        }
        let (pause, ready) = oneshot::channel();
        let mut screen = Screen::setup("y", "");
        screen.pause = Some(pause);
        let (job, _) = review(
            &root,
            fixture.command("init"),
            fixture.as_ref(),
            &mut screen,
        )
        .await
        .unwrap();
        let server = registry::reserve_storage(&root).await.unwrap();
        let (signal, incoming) = oneshot::channel();
        let account = fixture.account();
        let task = standalone(server, &account, account.execute(job, &mut screen), async {
            incoming.await.unwrap()
        });
        let contender = async {
            ready.await.unwrap();
            assert!(fixture.locked());
            let active = status(&root).await;
            assert!(active.storage && !active.host);
            assert!(matches!(
                registry::storage_host(&root).await,
                Err(Error::Storage(Failure::Busy))
            ));
            assert!(matches!(
                registry::select(&root, &Operation::Start(Owner::Host, &[]), false).await,
                Err(Error::Rejected(Rejection::Conflict))
            ));
            if interrupt {
                signal.send(()).unwrap();
            } else {
                stop(&root).await;
                assert!(!fixture.locked());
            }
        };
        let (result, ()) = timeout(WAIT, async { tokio::join!(task, contender) })
            .await
            .unwrap();
        assert!(matches!(result, Err(Error::Interrupted)));
        assert!(!fixture.locked() && !status(&root).await.storage);
        assert!(matches!(
            fixture.run("status", &mut Screen::default()).await,
            Err(Error::Storage(Failure::Missing))
        ));
    }
}

#[tokio::test]
async fn changing_selection_after_consent_or_losing_the_host_never_replays_standalone() {
    let dir = PrivateDir::new();
    let root = dir.0.join("c");
    let fixture = Fixture::new(&dir);
    assert!(registry::storage_host(&root).await.unwrap().is_none());
    let Selection::Own(server, ..) =
        registry::select(&root, &Operation::Start(Owner::Host, &[]), false)
            .await
            .unwrap()
    else {
        panic!("no host slot")
    };
    assert!(matches!(
        registry::reserve_storage(&root).await,
        Err(Error::Unknown)
    ));
    let lost = async {
        let mut screen = Screen::default();
        assert!(matches!(
            fixture.run("status", &mut screen).await,
            Err(Error::Unknown)
        ));
    };
    let close = async {
        let (ready, wait) = oneshot::channel();
        let ready = Mutex::new(Some(ready));
        tokio::select! {
            result = server.serve(async |request| {
                let Request::Storage(mut connection) = request else { panic!("unexpected operation") };
                assert!(connection.storage_request().await?.is_some());
                ready.lock().unwrap().take().unwrap().send(()).unwrap();
                std::future::pending().await
            }) => panic!("unexpected exit: {}", result.is_ok()),
            _ = wait => {}
        }
        server.close().unwrap();
    };
    timeout(WAIT, async {
        tokio::join!(lost, close);
    })
    .await
    .unwrap();
    assert_eq!(fixture.opens.load(Ordering::SeqCst), 0);
    assert!(!root.join("storage").exists());
}

#[tokio::test]
async fn a_one_sided_setup_and_an_uncertain_switch_are_not_permission_to_recreate() {
    for cut in [None, Some(ProtectionCut::AfterSwitch)] {
        let dir = PrivateDir::new();
        let fixture = Fixture::new(&dir);
        if fixture.anchor.is_none() {
            return;
        }
        if let Some(cut) = cut {
            fixture.memory.inject_cut(cut);
        }
        let mut screen = Screen::setup("yes", if cut.is_some() { "y" } else { "no" });
        let expected = if cut.is_some() {
            Failure::UnknownOutcome
        } else {
            Failure::Cancelled
        };
        assert!(
            matches!(fixture.run("init", &mut screen).await, Err(Error::Storage(reason)) if reason == expected)
        );
        assert!(!fixture.locked());
        assert!(matches!(
            fixture.run("init", &mut Screen::setup("y", "")).await,
            Err(Error::Storage(Failure::Missing))
        ));
        let recovered = fixture.run("status", &mut Screen::default()).await;
        if cut.is_some() {
            assert_eq!(recovered.unwrap(), (Report::Verified, false));
        } else {
            assert!(matches!(recovered, Err(Error::Storage(Failure::Missing))));
        }
    }
}

#[tokio::test]
async fn enrollment_requires_exact_nonsecret_fields_and_an_exclusive_private_file() {
    use enrollment::{Fields, Settings};
    let dir = PrivateDir::new();
    let fixture = Fixture::new(&dir);
    let path = dir.0.join("config/isolated");
    assert!(!enrollment::valid_file(&path.with_extension("kdbx")));
    for (name, value) in [
        ("--session-bus", "tcp:host=example"),
        (
            "--secret-collection-path",
            "/org/freedesktop/secrets/aliases/default",
        ),
        ("--secret-collection-label", "/not-for-display.kdbx"),
        ("--keepassxc-bin", "keepassxc"),
        ("--password", "not-for-display"),
    ] {
        assert!(Fields::default().set(name, value.into()).is_none());
    }
    if fixture.anchor.is_none() {
        return;
    }
    let mut screen = Screen::default();
    screen.input.extend(enrollment_answers());
    let mut notice = String::new();
    let proposal = enrollment::review(
        fixture.as_ref(),
        &path,
        Fields::default(),
        &mut screen,
        &mut notice,
    )
    .await
    .unwrap();
    let bus = format!(
        "unix:path=/run/user/{}/bus",
        rustix::process::geteuid().as_raw()
    );
    assert!(screen.input.is_empty() && notice.contains(&bus));
    assert!(!dir.0.join("config").exists());
    let inspect = || Settings::inspect(fixture.as_ref(), &path);
    let saved = inspect().unwrap().install(&proposal).unwrap();
    assert_eq!(path.metadata().unwrap().mode() & 0o7777, 0o600);
    assert_eq!(
        dir.0.join("config").metadata().unwrap().mode() & 0o7777,
        0o700
    );
    let values: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(values.as_object().unwrap().len(), 4);
    assert_eq!(values["bus_address"], bus);
    assert!(inspect().unwrap().saved.as_ref() == Some(&saved));
    assert!(matches!(
        inspect().unwrap().install(&proposal),
        Err(Failure::Enrollment)
    ));
    fs::rename(&path, dir.0.join("original")).unwrap();
    symlink("../original", &path).unwrap();
    assert!(matches!(inspect(), Err(Failure::Enrollment)));
}

#[test]
fn operation_errors_never_forward_raw_details_or_confuse_corruption_with_absence() {
    for (error, expected) in [
        (
            LocalStoreError::CorruptLocalData("not-for-display".into()),
            "CorruptLocalData",
        ),
        (LocalStoreError::Io("not-for-display".into()), "Preserve"),
        (
            ProtectionError::CannotVerifyStore.into(),
            "Cannot verify this store with this key.",
        ),
        (LocalStoreError::OutcomeUnknown, "Outcome unknown."),
        (
            ProtectionError::Unsupported.into(),
            "Unsupported key service",
        ),
        (
            ProtectionError::MissingKey.into(),
            "Recover the original pair",
        ),
    ] {
        let failure = Failure::from(error);
        let frame = serde_json::to_string(&Outcome::Err(failure)).unwrap();
        let (code, message) = Error::Storage(failure).diagnostic();
        assert_eq!(code, 1);
        assert!(message.contains(expected));
        assert!(!frame.contains("not-for-display") && !message.contains("not-for-display"));
    }
}
