use collective_working_folder::catalog::{EDITIONS, FOLDERS};
use collective_working_folder::{Catalog, Directory};

use super::*;

impl Fixture {
    fn create_command(&self, exclusions: &[&str]) -> Command {
        let mut args = vec![
            "--store-dir".into(),
            self.base.join("account").into_os_string(),
        ];
        #[cfg(target_os = "linux")]
        args.extend([
            "--enrollment-file".into(),
            self.base.join("config/enrollment").into_os_string(),
        ]);
        for &path in exclusions {
            args.extend(["--exclude".into(), path.into()]);
        }
        Command::create(args.into_iter()).unwrap()
    }

    async fn register(
        self: &Arc<Self>,
        folder: &Path,
        exclusions: &[&str],
        tty: &mut impl Terminal,
    ) -> Result<(Report, bool), Error> {
        create::request(
            &self.base.join("c"),
            self.create_command(exclusions),
            &Directory::open(folder).unwrap(),
            tty,
            self.account(),
            &mut Interrupt::install().unwrap(),
        )
        .await
    }

    async fn reopen_bindings(&self, count: usize) -> Catalog {
        assert!(!self.locked());
        let RecoveryOutcome::Selected(checkpoint) = self.memory.recover().unwrap() else {
            panic!("lost the prepared store");
        };
        assert_eq!(checkpoint.revision, count as u64);
        let store = self.memory.store();
        assert_eq!(
            store.list_metadata_keys(&FOLDERS).await.unwrap().len(),
            count
        );
        for ns in [
            EDITIONS,
            collective_storage::LOCAL_COMMITS_NAMESPACE,
            MetadataNamespace::COLLECTION_HEADS,
        ] {
            assert!(store.list_metadata_keys(&ns).await.unwrap().is_empty());
        }
        assert!(store.list_object_cids().await.unwrap().is_empty());
        assert!(store.pinned_cids().await.unwrap().is_empty());
        let catalog = Catalog::open(&self.base.join("account"), &store)
            .await
            .unwrap();
        self.memory.simulate_crash();
        catalog
    }
}

fn first_use(register: &str) -> Screen {
    let mut screen = Screen::setup("yes", "y");
    screen.input.push_back(register.into());
    screen
}

#[tokio::test]
async fn separate_decisions_leave_nothing_then_only_storage_then_an_empty_folder_binding() {
    let dir = PrivateDir::new();
    let fixture = Fixture::new(&dir);
    let folder = dir.0.join("web");
    fs::create_dir(&folder).unwrap();
    for answer in ["", "no"] {
        let mut screen = Screen::setup(answer, "");
        let error = fixture
            .register(&folder, &[], &mut screen)
            .await
            .unwrap_err();
        if fixture.anchor.is_none() {
            assert!(matches!(error, Error::Storage(Failure::Location)));
            return;
        }
        assert_eq!(
            error.diagnostic(),
            (1, "Storage not prepared. Nothing written.")
        );
        for text in [
            "Standalone",
            "1 GiB",
            "6 GiB",
            "Prepare protected storage? [y/N]",
        ] {
            assert!(screen.text.contains(text));
        }
        assert!(!screen.text.contains("Start a local collection"));
        assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 1);
        fixture.vault.verify_uninitialized().unwrap();
    }
    let mut screen = first_use("");
    let error = fixture
        .register(&folder, &[], &mut screen)
        .await
        .unwrap_err();
    assert_eq!(
        error.diagnostic(),
        (1, "Storage ready. Folder not registered.")
    );
    let (_, ready) = screen
        .text
        .split_once("reopen the saved vault? [y/N]")
        .unwrap();
    assert!(ready.contains("Account store ready. No folder registered yet."));
    assert!(ready.contains("Included: (none)") && ready.contains("Excluded: (none)"));
    assert!(ready.ends_with(&format!(
        "Start a local collection in {}? [y/N] ",
        folder.display()
    )));
    assert!(screen.input.is_empty());
    fixture.reopen_bindings(0).await;

    let mut screen = Screen::answers(&["y"]);
    let (report, hosted) = fixture.register(&folder, &[], &mut screen).await.unwrap();
    assert_eq!((report, hosted), (Report::Registered, false));
    assert!(!screen.text.contains("Prepare") && screen.input.is_empty());
    let (mut out, mut err) = (Vec::new(), Vec::new());
    write_report(report, hosted, &mut out, &mut err).unwrap();
    assert!(out.is_empty());
    let receipt = String::from_utf8(err).unwrap();
    assert!(receipt.starts_with("Files unchanged. No editions yet.\nAdd files here"));
    assert!(!receipt.contains("commit") && !receipt.contains("status"));
    let catalog = fixture.reopen_bindings(1).await;
    let caller = Directory::open(&folder).unwrap();
    assert!(catalog.history(&caller).unwrap().saved_base().is_none());
    assert_eq!(fs::read_dir(&folder).unwrap().count(), 0);
    let current = status(&dir.0.join("c")).await;
    assert!(
        !current.host
            && !current.storage
            && !current.readers.occupied()
            && !current.shares.occupied()
    );
}

#[tokio::test]
async fn storage_and_control_cannot_overlap_even_below_an_exclusion_before_setup() {
    let dir = PrivateDir::new();
    let fixture = Fixture::new(&dir);
    for path in [
        "account",
        "account/child",
        "c/child",
        #[cfg(target_os = "linux")]
        "config",
        #[cfg(target_os = "linux")]
        "config/enrollment/child",
    ] {
        let path = dir.0.join(path);
        fs::create_dir_all(&path).unwrap();
        assert!(matches!(
            fixture
                .register(&path, &["enrollment", "store"], &mut Screen::default())
                .await,
            Err(Error::Storage(Failure::FolderOverlap))
        ));
    }
    let folder = dir.0.join("work");
    fs::create_dir(&folder).unwrap();
    let args = [
        "--store-dir".into(),
        folder.join("hidden/data").into_os_string(),
        "--exclude".into(),
        "hidden".into(),
        #[cfg(target_os = "linux")]
        "--enrollment-file".into(),
        #[cfg(target_os = "linux")]
        dir.0.join("unused").into_os_string(),
    ];
    assert!(matches!(
        create::request(
            &dir.0.join("c"),
            Command::create(args.into_iter()).unwrap(),
            &Directory::open(&folder).unwrap(),
            &mut Screen::default(),
            fixture.account(),
            &mut Interrupt::install().unwrap(),
        )
        .await,
        Err(Error::Storage(Failure::FolderOverlap))
    ));
    assert!(!folder.join("hidden").exists());
    assert_eq!(fixture.opens.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn exact_exclusions_survive_reopen_and_do_not_enable_nested_registration() {
    let dir = PrivateDir::new();
    let fixture = Fixture::new(&dir);
    if fixture.anchor.is_none() {
        return;
    }
    let folder = dir.0.join("work/web");
    fs::create_dir_all(folder.join("private")).unwrap();
    fs::create_dir(folder.join("empty")).unwrap();
    fs::write(folder.join("private/hidden"), b"excluded").unwrap();
    fs::write(folder.join("private.txt"), b"not excluded").unwrap();
    fs::write(folder.join(".hidden"), b"contents").unwrap();
    let exclusions = ["private", "new.tmp"];
    let mut screen = first_use("yes");
    fixture
        .register(&folder, &exclusions, &mut screen)
        .await
        .unwrap();
    for expected in [
        "Included: .hidden (8 B)",
        "Included: empty (directory)",
        "Included: private.txt (12 B)",
        "Excluded: private (fixed)",
        "Excluded: new.tmp (fixed)",
    ] {
        assert!(screen.text.contains(expected), "missing {expected}");
    }
    assert!(!screen.text.contains("private/hidden") && !screen.text.contains("not excluded"));
    fs::write(folder.join("new.tmp"), b"later").unwrap();
    for path in [&folder, &folder.join("private"), &dir.0.join("work")] {
        assert!(matches!(
            fixture.register(path, &[], &mut Screen::default()).await,
            Err(Error::Storage(Failure::FolderConflict))
        ));
    }
    let catalog = fixture.reopen_bindings(1).await;
    let caller = Directory::open(&folder).unwrap();
    let binding = catalog.registry().require(&caller).unwrap();
    assert_eq!(binding.exclusions(), exclusions);
    assert!(binding.is_excluded("new.tmp").unwrap());
    assert!(binding.is_excluded("private/hidden").unwrap());
    assert!(!binding.is_excluded("private.txt").unwrap());
    assert_eq!(fs::read(folder.join(".hidden")).unwrap(), b"contents");
    assert_eq!(fs::read_dir(&folder).unwrap().count(), 5);
}

struct DuringReview<F>(Option<F>);

impl<F: FnOnce()> Terminal for DuringReview<F> {
    async fn ask(&mut self, message: &str) -> Result<String, Error> {
        assert!(message.contains("Start a local collection in"));
        self.0.take().unwrap()();
        Ok("y".into())
    }
}

#[tokio::test]
async fn recheck_exact_bytes_identity_and_unsafe_boundaries_before_flushing() {
    let dir = PrivateDir::new();
    let fixture = Fixture::new(&dir);
    if fixture.anchor.is_none() {
        return;
    }
    fixture
        .run("init", &mut Screen::setup("y", "y"))
        .await
        .unwrap();
    let folder = dir.0.join("web");
    fs::create_dir(&folder).unwrap();
    let page = folder.join("page");
    fs::write(&page, b"1890").unwrap();
    let mut edit = DuringReview(Some(|| fs::write(&page, b"1891").unwrap()));
    assert!(matches!(
        fixture.register(&folder, &[], &mut edit).await,
        Err(Error::Storage(Failure::FolderChanged))
    ));
    let link = folder.join("private");
    let mut replace = DuringReview(Some(|| symlink(&page, &link).unwrap()));
    assert!(
        fixture
            .register(&folder, &["private"], &mut replace)
            .await
            .is_err()
    );
    assert!(matches!(
        fixture
            .register(&folder, &["private"], &mut Screen::default())
            .await,
        Err(Error::Storage(Failure::FolderInput))
    ));
    fs::remove_file(&link).unwrap();
    let moved = dir.0.join("original");
    let mut swap = DuringReview(Some(|| {
        fs::rename(&folder, &moved).unwrap();
        fs::create_dir(&folder).unwrap();
        fs::write(&page, b"1891").unwrap();
    }));
    assert!(matches!(
        fixture.register(&folder, &[], &mut swap).await,
        Err(Error::Storage(Failure::FolderChanged))
    ));
    fixture.reopen_bindings(0).await;
    assert_eq!(fs::read(moved.join("page")).unwrap(), b"1891");
}

#[tokio::test]
async fn busy_or_orphaned_is_not_first_use_and_a_failed_open_never_offers_setup() {
    let dir = PrivateDir::new();
    let fixture = Fixture::new(&dir);
    if fixture.anchor.is_none() {
        return;
    }
    let folder = dir.0.join("web");
    fs::create_dir(&folder).unwrap();
    let mut lock = control::directory(&dir.0.join("account"), true)
        .unwrap()
        .unwrap();
    assert!(lock.try_lock().unwrap());
    let mut screen = Screen::setup("y", "y");
    assert!(matches!(
        fixture.register(&folder, &[], &mut screen).await,
        Err(Error::Storage(Failure::Busy))
    ));
    assert!(!screen.text.contains("Prepare protected storage"));
    drop(lock);
    let mut screen = Screen::setup("y", "no");
    assert!(matches!(
        fixture.register(&folder, &[], &mut screen).await,
        Err(Error::Storage(Failure::Cancelled))
    ));
    assert!(!screen.text.contains("Start a local collection"));
    let mut screen = Screen::setup("yes", "yes");
    assert!(matches!(
        fixture.register(&folder, &[], &mut screen).await,
        Err(Error::Storage(Failure::Missing))
    ));
    assert!(!screen.text.contains("Prepare protected storage"));
    assert!(!dir.0.join("account/store").exists());
}

async fn reader_and_share(root: &Path, link: crate::link::PublicLink) {
    let entries = crate::import::Entries::from([("page".into(), Some(b"preview".to_vec()))]);
    let snapshot = crate::import::build(&entries).unwrap();
    let slot = control::Attachment::connect(&root.join("host"))
        .await
        .unwrap()
        .reserve("web")
        .await
        .unwrap()
        .unwrap();
    let mut offer = slot.transfer(snapshot.root().cid(), entries).await.unwrap();
    offer.proposal().await.unwrap().unwrap();
    offer.commit().await.unwrap().unwrap();
    let join = Operation::Join(crate::session::Join {
        link,
        requested: None,
    });
    let Selection::Prepared(reader, _) = registry::select(root, &join, false).await.unwrap() else {
        panic!("no attached reader")
    };
    reader.commit().await.unwrap().unwrap();
}

#[tokio::test]
async fn attached_setup_uses_the_callers_folder_not_a_same_named_reader_or_share() {
    let dir = PrivateDir::new();
    let root = dir.0.join("c");
    let service = Fixture::new(&dir);
    let client = Fixture::new(&dir);
    if client.anchor.is_none() {
        return;
    }
    let folder = dir.0.join("web");
    fs::create_dir(&folder).unwrap();
    fs::write(folder.join(".mine"), b"local").unwrap();
    let excluded: Vec<_> = (0..100)
        .map(|i| format!("tmp-{i:02}-{}", "a".repeat(180)))
        .collect();
    let owner = service.clone();
    let commands = crate::session::tests::with_root_only_peer(async move |link| {
        let root = client.base.join("c");
        let folder = client.base.join("web");
        reader_and_share(&root, link).await;
        let before = status(&root).await;
        assert!(!before.storage && before.readers.joined[0].alias == "web");
        assert_ne!(
            &before.readers.joined[0].root,
            before.shares.active[0].link.root()
        );
        owner.vault.keys.set_access(KeyAccess::Locked);
        let mut screen = Screen::setup("yes", "yes");
        assert!(matches!(
            client.register(&folder, &[], &mut screen).await,
            Err(Error::Storage(Failure::Locked))
        ));
        assert!(!screen.text.contains("Prepare protected storage"));
        owner.vault.keys.set_access(KeyAccess::Unlocked);
        let mut screen = Screen::setup("n", "");
        assert!(matches!(
            client.register(&folder, &[], &mut screen).await,
            Err(Error::Storage(Failure::Declined))
        ));
        assert!(!client.base.join("account").exists());
        let mut screen = first_use("y");
        let paths: Vec<_> = excluded.iter().map(String::as_str).collect();
        assert_eq!(
            client.register(&folder, &paths, &mut screen).await.unwrap(),
            (Report::Registered, true)
        );
        assert!(screen.input.is_empty() && screen.text.contains("Foreground host"));
        assert!(screen.text.len() > control::MAX_BODY);
        assert!(screen.text.contains("Included: .mine (5 B)"));
        assert!(screen.text.contains("Excluded: tmp-99-"));
        assert!(!screen.text.contains("Included: page"));
        assert!(owner.locked() && status(&root).await.storage);
        let other = client.base.join("other");
        fs::create_dir(&other).unwrap();
        let mut unattended = client.create_command(&[]);
        unattended.non_interactive = true;
        assert!(matches!(
            create::request(
                &root,
                unattended,
                &Directory::open(&other).unwrap(),
                &mut Screen::default(),
                client.account(),
                &mut Interrupt::install().unwrap(),
            )
            .await,
            Err(Error::Storage(Failure::CreateTerminal))
        ));
        let mut decline = Screen::answers(&["no"]);
        assert!(matches!(
            client.register(&other, &[], &mut decline).await,
            Err(Error::Storage(Failure::RegistrationDeclined))
        ));
        assert!(!decline.text.contains("Prepare protected storage"));
        owner.vault.keys.set_access(KeyAccess::Missing);
        assert!(matches!(
            client.register(&other, &[], &mut Screen::default()).await,
            Err(Error::Storage(Failure::Missing))
        ));
        owner.vault.keys.set_access(KeyAccess::Unlocked);
        let after = status(&root).await;
        assert!(after.host && !after.storage && !owner.locked());
        assert_eq!(after.shares.active.len(), 1);
        assert_eq!(after.shares.active[0].link, before.shares.active[0].link);
        assert_eq!(after.shares.stored, before.shares.stored);
        assert_eq!(after.readers.joined.len(), 1);
        assert_eq!(after.readers.joined[0].root, before.readers.joined[0].root);
        assert_eq!(after.readers.total, before.readers.total);
        assert_eq!(client.opens.load(Ordering::SeqCst), 0);
        stop(&root).await;
    });
    timeout(WAIT, async {
        tokio::join!(biased; host(&root, service.account()), commands);
    })
    .await
    .unwrap();
    let catalog = service.reopen_bindings(1).await;
    let caller = Directory::open(&folder).unwrap();
    let paths = catalog.registry().require(&caller).unwrap();
    assert_eq!(paths.exclusions().len(), 100);
    assert!(paths.exclusions()[99].starts_with("tmp-99-"));
}

struct Wait(oneshot::Sender<()>, oneshot::Receiver<()>);

impl Terminal for Option<Wait> {
    async fn ask(&mut self, message: &str) -> Result<String, Error> {
        assert!(message.contains("Start a local collection in"));
        let Wait(ready, release) = self.take().unwrap();
        ready.send(()).unwrap();
        release.await.unwrap();
        Ok("yes".into())
    }
}

#[tokio::test]
async fn stop_interrupts_a_standalone_registration_and_releases_the_store() {
    let dir = PrivateDir::new();
    let fixture = Fixture::new(&dir);
    if fixture.anchor.is_none() {
        return;
    }
    fixture
        .run("init", &mut Screen::setup("y", "y"))
        .await
        .unwrap();
    let folder = dir.0.join("web");
    fs::create_dir(&folder).unwrap();
    let (ready, waiting) = oneshot::channel();
    let (_resume, release) = oneshot::channel();
    let mut paused = Some(Wait(ready, release));
    let interrupt = async {
        waiting.await.unwrap();
        assert!(fixture.locked());
        stop(&dir.0.join("c")).await;
    };
    let (result, ()) = timeout(WAIT, async {
        tokio::join!(fixture.register(&folder, &[], &mut paused), interrupt)
    })
    .await
    .unwrap();
    assert_eq!(result.unwrap_err().diagnostic().0, 130);
    fixture.reopen_bindings(0).await;
}

#[tokio::test]
async fn a_concurrent_host_registration_invalidates_the_pending_review() {
    let dir = PrivateDir::new();
    let root = dir.0.join("c");
    let service = Fixture::new(&dir);
    let client = Fixture::new(&dir);
    if client.anchor.is_none() {
        return;
    }
    let folder = dir.0.join("web");
    fs::create_dir(&folder).unwrap();
    let commands = async {
        client
            .run("init", &mut Screen::setup("y", "y"))
            .await
            .unwrap();
        let (ready, waiting) = oneshot::channel();
        let (resume, release) = oneshot::channel();
        let mut paused = Some(Wait(ready, release));
        let loser = client.register(&folder, &["old"], &mut paused);
        let winner = async {
            waiting.await.unwrap();
            let mut screen = Screen::answers(&["yes"]);
            client
                .register(&folder, &["new"], &mut screen)
                .await
                .unwrap();
            resume.send(()).unwrap();
        };
        let (result, ()) = tokio::join!(loser, winner);
        assert!(matches!(
            result,
            Err(Error::Storage(Failure::FolderConflict))
        ));
        stop(&root).await;
    };
    timeout(WAIT, async {
        tokio::join!(biased; host(&root, service.account()), commands);
    })
    .await
    .unwrap();
    let catalog = service.reopen_bindings(1).await;
    let caller = Directory::open(&folder).unwrap();
    assert_eq!(
        catalog.registry().require(&caller).unwrap().exclusions(),
        ["new"]
    );
}

#[tokio::test]
async fn a_lost_registration_receipt_never_replays_with_a_different_owner() {
    let dir = PrivateDir::new();
    let root = dir.0.join("c");
    let service = Fixture::new(&dir);
    let client = Fixture::new(&dir);
    if client.anchor.is_none() {
        return;
    }
    let folder = dir.0.join("web");
    fs::create_dir(&folder).unwrap();
    let Selection::Own(server, ..) =
        registry::select(&root, &Operation::Start(Owner::Host, &[]), false)
            .await
            .unwrap()
    else {
        panic!("no host slot")
    };
    let account = service.account();
    let drop_reply = async {
        let (done, wait) = oneshot::channel();
        let done = Mutex::new(Some(done));
        tokio::select! {
            result = server.serve(async |request| {
                let Request::Storage(connection) = request else { panic!("unexpected request") };
                let reply = account.handle(&root, connection).await?.unwrap();
                assert_eq!(serde_json::from_slice::<Outcome>(&reply).unwrap(), Ok(Report::Registered));
                done.lock().unwrap().take().unwrap().send(()).unwrap();
                std::future::pending().await
            }) => panic!("unexpected shutdown: {}", result.is_ok()),
            _ = wait => {}
        }
        account.shutdown().await;
        server.close().unwrap();
    };
    let mut screen = first_use("y");
    let (result, ()) = timeout(WAIT, async {
        tokio::join!(client.register(&folder, &[], &mut screen), drop_reply)
    })
    .await
    .unwrap();
    assert!(matches!(result, Err(Error::Unknown)));
    assert_eq!(client.opens.load(Ordering::SeqCst), 0);
    assert!(!root.join("storage").exists());
    service.reopen_bindings(1).await;
}

#[tokio::test]
async fn key_failures_and_a_failed_binding_flush_preserve_prior_state() {
    let dir = PrivateDir::new();
    let fixture = Fixture::new(&dir);
    if fixture.anchor.is_none() {
        return;
    }
    let original = dir.0.join("one");
    let next = dir.0.join("two");
    fs::create_dir(&original).unwrap();
    fs::create_dir(&next).unwrap();
    fixture
        .register(&original, &[], &mut first_use("y"))
        .await
        .unwrap();
    for (access, expected) in [
        (KeyAccess::Locked, Failure::Locked),
        (KeyAccess::Unavailable, Failure::Unavailable),
        (KeyAccess::Denied, Failure::Denied),
        (KeyAccess::Missing, Failure::Missing),
    ] {
        fixture.vault.keys.set_access(access);
        assert!(matches!(
            fixture.register(&next, &[], &mut Screen::default()).await,
            Err(Error::Storage(error)) if error == expected
        ));
    }
    fixture.vault.keys.set_access(KeyAccess::Unlocked);
    fixture.memory.inject_cut(ProtectionCut::BeforeFlush);
    assert!(matches!(
        fixture
            .register(&next, &[], &mut Screen::answers(&["yes"]))
            .await,
        Err(Error::Storage(Failure::UnknownOutcome))
    ));
    let catalog = fixture.reopen_bindings(1).await;
    assert!(
        catalog
            .history(&Directory::open(&original).unwrap())
            .is_ok()
    );
    assert!(
        catalog
            .registry()
            .resolve(&Directory::open(&next).unwrap())
            .unwrap()
            .is_none()
    );
}
