//! Real directory handles and control streams, disposable protected storage.

use std::collections::{BTreeMap, BTreeSet};

use collective_fs::public_v1::build::{Input, SnapshotLimits, build_snapshot};
use collective_fs::public_v1::reader::{Bytes, Limits, Reader, Snapshot};
use collective_object::{
    Cid, Commit, CommitBounds, FormatPolicy::DurableOnly, ObjectBounds, decode_commit_object,
    verify_and_decode_envelope,
};
use collective_runtime::ChaCha20Rng;
use collective_storage::{LOCAL_COMMITS_NAMESPACE, LocalStore, RecordKey, StoreRecord};
use collective_working_folder::catalog::{EDITIONS, FOLDERS};
use collective_working_folder::{Catalog, Directory};

use super::*;
use save::{Save, Status as SavedStatus, Ticket};

#[derive(Default)]
pub(super) struct Probe {
    refuse: Option<Failure>,
    fail_after: Option<usize>,
    later_edit: Option<PathBuf>,
    order: Vec<RecordKey>,
    staged: usize,
}

impl Probe {
    pub(super) fn preflight(&mut self, puts: &[StoreRecord]) -> Result<(), Failure> {
        self.staged = 0;
        self.order = puts.iter().map(|put| put.key.clone()).collect();
        if let Some(error) = self.refuse.take() {
            return Err(error);
        }
        Ok(())
    }

    pub(super) fn staged(&mut self, key: &RecordKey) -> Result<(), Failure> {
        assert!(self.order[self.staged] == *key);
        self.staged += 1;
        if let Some(path) = self.later_edit.take() {
            fs::write(path, b"later").unwrap();
        }
        if self.fail_after == Some(self.staged) {
            return Err(LocalStoreError::Io("interrupted write".into()).into());
        }
        Ok(())
    }
}

fn proposal(id: u8, note: &str) -> Save {
    Save::Review {
        operation: [id; 16],
        note: note.into(),
    }
}

struct Lab {
    dir: PrivateDir,
    service: Arc<Fixture>,
    folder: PathBuf,
    control: PathBuf,
}

impl Lab {
    async fn new() -> Self {
        let dir = PrivateDir::new();
        let service = Fixture::new(&dir);
        let account = dir.0.join("account");
        drop(control::directory(&account, true).unwrap().unwrap());
        *service.vault.confirm.lock().unwrap() = Some(Box::new(|_| true));
        service.memory.create().unwrap();
        service.vault.confirm.lock().unwrap().take();
        let folder = dir.0.join("web");
        fs::create_dir(&folder).unwrap();
        Catalog::register(
            &account,
            &mut service.memory.store(),
            Directory::open(&folder).unwrap(),
            &["private", "scratch"],
            &mut ChaCha20Rng::from_seed_u64(330),
        )
        .await
        .unwrap();
        service.memory.simulate_crash();
        Self {
            control: dir.0.join("c"),
            dir,
            service,
            folder,
        }
    }

    async fn send(
        &self,
        client: &Arc<Fixture>,
        caller: &Directory,
        save: Save,
        tty: &mut impl Terminal,
    ) -> Result<SavedStatus, Error> {
        save::request(
            &self.control,
            client.command("status").target().unwrap(),
            caller,
            save,
            tty,
            client.account(),
            &mut Interrupt::install().unwrap(),
        )
        .await
    }

    async fn run(&self, save: Save, tty: &mut impl Terminal) -> Result<SavedStatus, Error> {
        self.send(
            &self.service,
            &Directory::open(&self.folder).unwrap(),
            save,
            tty,
        )
        .await
    }

    async fn approve(&self, id: u8, note: &str) -> Ticket {
        let mut tty = Screen::answers(&["yes"]);
        let result = self.run(proposal(id, note), &mut tty).await.unwrap();
        let ticket = tty.ticket.unwrap();
        assert_eq!(result, SavedStatus::Saved(ticket));
        ticket
    }

    async fn reopen(&self) -> (Arc<dyn LocalStore>, Vec<Commit>) {
        let RecoveryOutcome::Selected(checkpoint) = self.service.memory.recover().unwrap() else {
            panic!("lost account")
        };
        let store = self.service.memory.store();
        let catalog = Catalog::open(&self.dir.0.join("account"), &store)
            .await
            .unwrap();
        let caller = Directory::open(&self.folder).unwrap();
        let history = catalog.history(&caller).unwrap();
        let mut commits = Vec::new();
        let mut pins = BTreeSet::new();
        let mut previous = None;
        for (i, receipt) in history.receipts().enumerate() {
            assert_eq!(receipt.edition.number, i as u64 + 1);
            let cid = &receipt.edition.commit;
            let raw = store.get_object(cid).await.unwrap();
            let (decoded, commit) = decode_commit_object(
                cid,
                &raw,
                None,
                &ObjectBounds::PUBLIC_V1,
                &CommitBounds::PUBLIC_V1,
                DurableOnly,
            )
            .unwrap();
            assert_eq!(decoded.links(), [commit.data_root().cid().clone()]);
            assert!(commit.parents().iter().all(|p| p.is_bare()));
            assert!(commit.parents().iter().map(|p| p.cid()).eq(previous));
            assert!(pins.insert(cid.clone()));
            previous = Some(cid);
            commits.push(commit);
        }
        assert_eq!(history.saved_base().map(|e| &e.commit), previous);
        assert_eq!(store.pinned_cids().await.unwrap(), pins);
        assert_eq!(checkpoint.revision, 1 + commits.len() as u64);
        assert!(
            store
                .list_metadata_keys(&MetadataNamespace::COLLECTION_HEADS)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(!store.storage_usage().await.unwrap().has_unflushed_changes);
        (store, commits)
    }
}

async fn entries(store: &dyn LocalStore, commit: &Commit) -> Snapshot {
    let limits = Limits {
        max_objects: 16_384,
        max_work: 32_768,
        max_bytes: 32 << 20,
    };
    Reader::new(
        commit.data_root().cid().clone(),
        limits,
        async |cid: &Cid| store.get_object(cid).await.map(Bytes::Local),
    )
    .read_snapshot(SnapshotLimits {
        max_entries: 4096,
        max_content_bytes: 16 << 20,
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn no_implicit_approval_no_empty_editions_and_no_source_replacement() {
    let lab = Lab::new().await;
    let mut tty = Screen::default();
    assert!(matches!(
        save::run(
            &lab.control,
            &lab.service.command("status"),
            "test".into(),
            &mut None,
            &mut Interrupt::install().unwrap()
        )
        .await,
        Err(Error::Storage(Failure::SaveTerminal))
    ));
    assert!(matches!(
        lab.run(proposal(1, ""), &mut tty).await,
        Err(Error::Storage(Failure::NothingChanged))
    ));
    let page = lab.folder.join("page");
    fs::write(&page, b"1890").unwrap();
    assert!(matches!(
        lab.run(proposal(1, &"n".repeat(4097)), &mut tty).await,
        Err(Error::Storage(Failure::SaveNote))
    ));
    for answer in ["", "no"] {
        let mut tty = Screen::answers(&[answer]);
        assert!(matches!(
            lab.run(proposal(1, ""), &mut tty).await,
            Err(Error::Storage(Failure::SaveDeclined))
        ));
        assert!(tty.ticket.is_none() && tty.text.ends_with("[y/N] "));
    }
    struct Edit(PathBuf);
    impl Terminal for Edit {
        async fn ask(&mut self, _: &str) -> Result<String, Error> {
            fs::write(&self.0, b"1891").unwrap();
            Ok("yes".into())
        }
    }
    assert!(matches!(
        lab.run(proposal(1, ""), &mut Edit(page.clone())).await,
        Err(Error::Storage(Failure::SaveInput))
    ));
    assert_eq!(fs::read(&page).unwrap(), b"1891");
    let (store, commits) = lab.reopen().await;
    assert!(commits.is_empty() && store.list_object_cids().await.unwrap().is_empty());
    assert_eq!(lab.approve(2, "one").await.number, 1);
    assert!(matches!(
        lab.run(proposal(3, "different note"), &mut tty).await,
        Err(Error::Storage(Failure::NothingChanged))
    ));
    assert_eq!(lab.reopen().await.1.len(), 1);
    let state = status(&lab.control).await;
    assert!(!state.host && !state.storage && !state.shares.occupied());
}

#[tokio::test]
async fn attached_review_spans_frames_and_a_competing_winner_invalidates_the_old_base() {
    let lab = Lab::new().await;
    let client = Fixture::new(&lab.dir);
    let sub = lab.folder.join("posts");
    fs::create_dir(&sub).unwrap();
    let old = lab.folder.join("old");
    fs::write(&old, b"removed").unwrap();
    lab.approve(1, "original").await;
    fs::remove_file(&old).unwrap();
    fs::write(lab.folder.join("private"), b"never read").unwrap();
    for i in 0..300 {
        fs::write(sub.join(format!("page-{i:03}-{}", "a".repeat(50))), b"same").unwrap();
    }
    let commands = async {
        let stale = Directory::open(&sub).unwrap();
        let away = lab.dir.0.join("away");
        fs::rename(&sub, &away).unwrap();
        fs::create_dir(&sub).unwrap();
        assert!(matches!(
            lab.send(&client, &stale, proposal(2, ""), &mut Screen::default())
                .await,
            Err(Error::Storage(Failure::SaveChanged))
        ));
        fs::remove_dir(&sub).unwrap();
        fs::rename(&away, &sub).unwrap();
        let caller = Directory::open(&sub).unwrap();
        struct Pause(oneshot::Sender<()>, oneshot::Receiver<()>);
        impl Terminal for Option<Pause> {
            async fn ask(&mut self, text: &str) -> Result<String, Error> {
                assert!(text.len() > control::MAX_BODY);
                assert!(text.contains("Removed: old (7 B)"));
                assert!(text.contains("Added: posts/page-299-"));
                assert!(text.contains("Excluded: private\nExcluded: scratch"));
                assert!(text.contains("Last edition: 1") && text.contains("loser"));
                assert!(!text.contains("never read"));
                let Pause(ready, resume) = self.take().unwrap();
                ready.send(()).unwrap();
                resume.await.unwrap();
                Ok("yes".into())
            }
        }
        let (ready, waiting) = oneshot::channel();
        let (resume, release) = oneshot::channel();
        let mut paused = Some(Pause(ready, release));
        let stalled = lab.send(&client, &caller, proposal(2, "loser"), &mut paused);
        let winner = async {
            waiting.await.unwrap();
            let mut tty = Screen::answers(&["y"]);
            let saved = lab
                .send(&client, &caller, proposal(3, "winner"), &mut tty)
                .await
                .unwrap();
            assert_eq!(saved, SavedStatus::Saved(tty.ticket.unwrap()));
            resume.send(()).unwrap();
        };
        let (loser, ()) = tokio::join!(stalled, winner);
        assert!(matches!(loser, Err(Error::Storage(Failure::SaveChanged))));
        assert_eq!(client.opens.load(Ordering::SeqCst), 0);
        let state = status(&lab.control).await;
        assert!(state.host && state.readers.joined.is_empty() && !state.shares.occupied());
        stop(&lab.control).await;
    };
    timeout(WAIT, async {
        tokio::join!(biased; host(&lab.control, lab.service.account()), commands);
    })
    .await
    .unwrap();
    let (store, commits) = lab.reopen().await;
    assert_eq!(commits.len(), 2);
    assert_eq!(commits[1].message(), "winner");
    assert_eq!(entries(&store, &commits[1]).await.len(), 301);
}

#[tokio::test]
async fn lost_attached_acknowledgement_is_only_resolved_by_an_explicit_lookup() {
    let lab = Lab::new().await;
    fs::write(lab.folder.join("page"), b"first").unwrap();
    let client = Fixture::new(&lab.dir);
    let caller = Directory::open(&lab.folder).unwrap();
    let Selection::Own(server, ..) =
        registry::select(&lab.control, &Operation::Start(Owner::Host, &[]), false)
            .await
            .unwrap()
    else {
        panic!("no host slot")
    };
    let account = lab.service.account();
    let mut tty = Screen::answers(&["yes"]);
    let submit = lab.send(&client, &caller, proposal(1, "one"), &mut tty);
    let drop_reply = async {
        let (done, wait) = oneshot::channel();
        let done = Mutex::new(Some(done));
        tokio::select! {
            result = server.serve(async |request| {
                let Request::Storage(connection) = request else { panic!("unexpected request") };
                let body = account.handle(&lab.control, connection).await?.unwrap();
                assert!(matches!(serde_json::from_slice::<Outcome>(&body).unwrap(), Ok(Report::Save(SavedStatus::Saved(_)))));
                done.lock().unwrap().take().unwrap().send(()).unwrap();
                std::future::pending().await
            }) => panic!("unexpected shutdown: {}", result.is_ok()),
            _ = wait => {}
        }
        account.shutdown().await;
        server.close().unwrap();
    };
    let (lost, ()) = timeout(WAIT, async { tokio::join!(submit, drop_reply) })
        .await
        .unwrap();
    assert!(matches!(lost, Err(Error::Storage(Failure::UnknownOutcome))));
    assert_eq!(client.opens.load(Ordering::SeqCst), 0);
    let ticket = tty.ticket.unwrap();
    fs::write(lab.folder.join("page"), b"later").unwrap();
    assert_eq!(
        lab.run(Save::Resolve(ticket), &mut Screen::default())
            .await
            .unwrap(),
        SavedStatus::Saved(ticket)
    );
    let (store, commits) = lab.reopen().await;
    assert_eq!(commits.len(), 1);
    assert_eq!(
        entries(&store, &commits[0]).await["page"].as_deref(),
        Some(b"first".as_slice())
    );
}

#[tokio::test]
async fn quota_and_interruptions_after_each_staged_record_leave_only_the_prior_edition() {
    let lab = Lab::new().await;
    let page = lab.folder.join("page");
    fs::write(&page, b"previous").unwrap();
    lab.approve(1, "first").await;
    let (store, commits) = lab.reopen().await;
    let original = store.storage_usage().await.unwrap();
    let inventory = store.list_object_cids().await.unwrap();
    let new = vec![7; 17_000];
    fs::write(&page, &new).unwrap();
    let space = Failure::Space {
        needed: 100,
        available: 99,
        budget: 1_000,
    };
    lab.service.saves.lock().unwrap().refuse = Some(space);
    assert!(matches!(
        lab.run(proposal(2, "second"), &mut Screen::answers(&["yes"])).await,
        Err(Error::Storage(error)) if error == space
    ));
    {
        let probe = lab.service.saves.lock().unwrap();
        assert_eq!(probe.staged, 0);
        assert!(matches!(&probe.order[..], [
            RecordKey::Object(_), RecordKey::Object(_), RecordKey::Object(_),
            RecordKey::Object(commit), RecordKey::Pin(pin),
            RecordKey::Metadata(receipt, _), RecordKey::Metadata(folder, _), RecordKey::Metadata(tip, _),
        ] if commit == pin && receipt == &EDITIONS && folder == &FOLDERS && tip == &LOCAL_COMMITS_NAMESPACE));
    }
    for boundary in 1..=8 {
        lab.service.saves.lock().unwrap().fail_after = Some(boundary);
        assert!(matches!(
            lab.run(proposal(2, "second"), &mut Screen::answers(&["yes"]))
                .await,
            Err(Error::Storage(Failure::Location))
        ));
        let (store, retained) = lab.reopen().await;
        assert_eq!(retained, commits);
        assert_eq!(store.list_object_cids().await.unwrap(), inventory);
        assert_eq!(store.storage_usage().await.unwrap(), original);
        assert_eq!(fs::read(&page).unwrap(), new);
    }
    lab.service.saves.lock().unwrap().fail_after = None;
    assert_eq!(lab.approve(3, "second").await.number, 2);
    let (store, commits) = lab.reopen().await;
    assert_eq!(
        entries(&store, &commits[0]).await["page"].as_deref(),
        Some(b"previous".as_slice())
    );
    assert_eq!(entries(&store, &commits[1]).await["page"], Some(new));
}

#[tokio::test]
async fn an_uncertain_barrier_fences_writes_and_recovers_only_the_approved_outcome() {
    for cut in [ProtectionCut::BeforeFlush, ProtectionCut::AfterFlush] {
        let lab = Lab::new().await;
        let page = lab.folder.join("page");
        fs::write(&page, b"first").unwrap();
        lab.approve(1, "first").await;
        fs::write(&page, b"reviewed").unwrap();
        lab.service.saves.lock().unwrap().later_edit = Some(page.clone());
        lab.service.memory.inject_cut(cut);
        let mut tty = Screen::answers(&["y"]);
        assert!(matches!(
            lab.run(proposal(2, "second"), &mut tty).await,
            Err(Error::Storage(Failure::UnknownOutcome))
        ));
        let ticket = tty.ticket.unwrap();
        let store = lab.service.memory.store();
        assert_eq!(store.flush().await, Err(LocalStoreError::OutcomeUnknown));
        assert_eq!(
            store.delete_metadata(&EDITIONS, b"x").await,
            Err(LocalStoreError::OutcomeUnknown)
        );
        let won = cut == ProtectionCut::AfterFlush;
        let expected = if won {
            SavedStatus::Saved(ticket)
        } else {
            SavedStatus::NotSaved(ticket)
        };
        assert_eq!(
            lab.run(Save::Resolve(ticket), &mut Screen::default())
                .await
                .unwrap(),
            expected
        );
        let (store, commits) = lab.reopen().await;
        assert_eq!(commits.len(), if won { 2 } else { 1 });
        let selected = entries(&store, commits.last().unwrap()).await;
        assert_eq!(
            selected["page"].as_deref(),
            Some(if won {
                b"reviewed".as_slice()
            } else {
                b"first".as_slice()
            })
        );
        assert_eq!(fs::read(&page).unwrap(), b"later");
        if won {
            assert!(matches!(
                lab.run(proposal(2, "reused"), &mut Screen::default()).await,
                Err(Error::Storage(Failure::SaveConflict))
            ));
            assert_eq!(lab.approve(3, "later").await.number, 3);
            assert_eq!(
                lab.run(Save::Resolve(ticket), &mut Screen::default())
                    .await
                    .unwrap(),
                expected
            );
            let (store, commits) = lab.reopen().await;
            store
                .delete_object(commits[1].data_root().cid())
                .await
                .unwrap();
            store.flush().await.unwrap();
            assert!(matches!(
                lab.run(Save::Resolve(ticket), &mut Screen::default()).await,
                Err(Error::Storage(Failure::Corrupt))
            ));
        }
    }
}

#[tokio::test]
async fn incremental_saves_match_every_reachable_byte_of_a_clean_public_import() {
    let lab = Lab::new().await;
    let album = lab.folder.join("album");
    fs::create_dir(&album).unwrap();
    let names: Vec<_> = (0..257).map(|i| format!("album/p{i:03}")).collect();
    for path in &names[..256] {
        fs::write(lab.folder.join(path), b"shared").unwrap();
    }
    fs::write(lab.folder.join("old"), b"previous").unwrap();
    let file = vec![9; 17_000];
    fs::write(lab.folder.join(".keep"), &file).unwrap();
    lab.approve(1, "flat").await;
    fs::remove_file(lab.folder.join("old")).unwrap();
    fs::write(lab.folder.join(&names[256]), b"shared").unwrap();
    fs::create_dir(lab.folder.join("empty")).unwrap();
    lab.approve(2, "indexed").await;
    fs::remove_file(lab.folder.join(&names[256])).unwrap();
    lab.approve(3, "shrink").await;
    fs::write(lab.folder.join(&names[256]), b"shared").unwrap();
    lab.approve(4, "regrow").await;

    let buffers = [file.as_slice()];
    let mut inputs: Vec<_> = names
        .iter()
        .rev()
        .map(|path| Input::File {
            path,
            buffers: &[b"shared"],
        })
        .collect();
    inputs.push(Input::Directory { path: "empty" });
    inputs.push(Input::File {
        path: ".keep",
        buffers: &buffers,
    });
    let clean = build_snapshot(
        &inputs,
        SnapshotLimits {
            max_entries: 4096,
            max_content_bytes: 16 << 20,
        },
    )
    .unwrap();
    let expected: BTreeMap<_, _> = clean
        .objects()
        .map(|(cid, raw)| (cid.clone(), Arc::<[u8]>::from(raw)))
        .collect();
    let (store, commits) = lab.reopen().await;
    for commit in [&commits[1], &commits[3]] {
        let root = commit.data_root().cid();
        assert_eq!(root, &clean.root);
        let mut actual = BTreeMap::new();
        let mut pending = vec![root.clone()];
        while let Some(cid) = pending.pop() {
            if actual.contains_key(&cid) {
                continue;
            }
            let raw = store.get_object(&cid).await.unwrap();
            let envelope =
                verify_and_decode_envelope(&cid, &raw, &ObjectBounds::PUBLIC_V1, DurableOnly)
                    .unwrap();
            pending.extend_from_slice(envelope.links());
            actual.insert(cid, raw);
        }
        assert!(
            actual == expected,
            "a reachable object differs from the clean import"
        );
    }
}
