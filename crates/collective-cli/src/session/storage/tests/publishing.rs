//! Synthetic saved editions, a separate offline signer and a protected
//! memory owner. Only this test coordinator supplies a first release.

use std::collections::BTreeMap;

use collective_object::FormatPolicy::DurableOnly;
use collective_object::public_collection::{self as v1, Authority, Head, Key, Reader};
use collective_object::{
    Cid, CollectionId, Commit, CommitBounds, CommitParentRef, CompressionCodec, EncodedObject,
    ObjectBounds, ObjectRef, Schema, WriteEncryption, encode_commit_object, encode_object,
};
use collective_runtime::ChaCha20Rng;
use collective_storage::{LocalStore, MetadataNamespace};
use collective_storage_fs::signing::{DailyKey, Lookup, Role, SigningProvider};
use collective_working_folder::{Catalog, Directory};
use sha2::{Digest, Sha256};

use super::*;
use publisher::{Approval, Decision, Destination, Installation, Proof, Status, Successor};

#[derive(Default)]
pub(super) struct Signers {
    items: Mutex<BTreeMap<Lookup, DailyKey>>,
    access: Mutex<Option<ProtectionError>>,
    insert_error: Mutex<Option<ProtectionError>>,
    lookup_error: Mutex<Option<(Lookup, ProtectionError)>>,
    release: Mutex<Option<Release>>,
}

struct Release {
    cut: Option<ProtectionCut>,
}

struct Provider<'a>(&'a Signers, &'a Work);

impl SigningProvider for Provider<'_> {
    fn insert(&self, key: DailyKey) -> Result<(), LocalStoreError> {
        if let Some(error) = self.0.insert_error.lock().unwrap().take() {
            return Err(error.into());
        }
        assert!(
            self.0
                .items
                .lock()
                .unwrap()
                .insert(key.lookup(), key)
                .is_none()
        );
        if !(self.1.confirmation())(VaultQuestion::Created) {
            return Err(ProtectionError::Cancelled.into());
        }
        Ok(())
    }

    fn with_key<T>(
        &self,
        id: &Lookup,
        use_key: impl FnOnce(&DailyKey) -> Result<T, LocalStoreError>,
    ) -> Result<T, LocalStoreError> {
        if let Some(error) = *self.0.access.lock().unwrap() {
            return Err(error.into());
        }
        if let Some((target, error)) = *self.0.lookup_error.lock().unwrap()
            && id == &target
        {
            return Err(error.into());
        }
        let items = self.0.items.lock().unwrap();
        use_key(items.get(id).ok_or(ProtectionError::MissingKey)?)
    }
}

impl MemoryHandle {
    pub(super) async fn publisher_operation(
        &self,
        target: &Target,
        request: &publisher::Request,
        work: &Work,
    ) -> Result<Status, Failure> {
        let store = self.memory.store();
        let keys = Provider(&self.signers, work);
        let owner = publisher::Owner {
            target,
            account_id: &|| Ok(self.store_id),
            store: store.as_ref(),
            keys: &keys,
            work,
        };
        let decision = owner.execute(request).await?;
        let status = decision.status();
        let release = self.signers.release.lock().unwrap().take();
        if let Some(Release { cut }) = release {
            let Decision::Ready(installation) = decision else {
                panic!("no release permit")
            };
            self.first_release(*installation, &keys, cut).await?;
        }
        Ok(status)
    }

    async fn first_release(
        &self,
        installation: Installation,
        keys: &Provider<'_>,
        cut: Option<ProtectionCut>,
    ) -> Result<(), Failure> {
        let store = self.memory.store();
        let id = &installation.authority.collection;
        let proof: Proof = serde_json::from_slice(&installation.policy.value).unwrap();
        let mut reader =
            Reader::start(id.clone(), &proof.genesis, MIB as usize, DurableOnly).unwrap();
        for (n, group) in proof.epochs.iter().enumerate() {
            let step = &group[0];
            reader
                .policy(n as u64 + 1, Some(&step.policy), Some(&step.endorsement))
                .unwrap();
        }
        let (cid, policy) = reader.policy_at(reader.epoch()).unwrap();
        assert_eq!(cid, &installation.authority.policy);
        let publisher = policy.publishers.keys[0];
        let [data, commit] = objects(None, 1, "");
        let mut head = Head {
            authority: installation.authority.clone(),
            seq: policy.minimum,
            publication_number: 1,
            target: commit.cid().clone(),
            previous: None,
            history_index: None,
            issued_at: None,
            valid_until: None,
            signatures: Vec::new(),
        };
        let signature = keys.with_key(&installation.publisher, |key| {
            key.sign_head(&publisher, &head)
        })?;
        head.signatures.push((publisher, signature));
        let raw = head.encode(DurableOnly).unwrap();
        let check = v1::Request {
            now: 0,
            historical: false,
            minimum: None,
        };
        assert_eq!(
            reader.head(&raw, Some(commit.raw_bytes()), check),
            Ok(v1::Outcome::Advance)
        );
        assert!(!store.contains_object(commit.cid()).await?);
        for object in [&data, &commit] {
            store
                .put_object(object.cid(), object.raw_bytes().into())
                .await?;
        }
        store.pin_object(commit.cid()).await?;
        store
            .put_metadata(
                &MetadataNamespace::COLLECTION_HEADS,
                id.as_canonical_bytes(),
                raw.into(),
            )
            .await?;
        for put in [
            installation.policy,
            installation.binding.expect("first release"),
        ] {
            store
                .put_metadata(&put.namespace, &put.key, put.value)
                .await?;
        }
        if let Some(point) = cut {
            self.memory.inject_cut(point);
        }
        Ok(store.flush().await?)
    }
}

fn objects(parent: Option<Cid>, version: u8, message: &str) -> [EncodedObject; 2] {
    let mut entity = Vec::new();
    Schema {
        namespace_uuid: 0x04c2ee80_579f_4c70_befa_10aa016c4ce9_u128.to_be_bytes(),
        entity_type: "synthetic-blog",
        schema_version: 1,
    }
    .encode_prefix(&mut entity)
    .unwrap();
    entity.push(version);
    let data = encode_object(
        &[],
        &entity,
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::PUBLIC_V1,
        DurableOnly,
    )
    .unwrap();
    let commit = Commit::new(
        ObjectRef::public(data.cid().clone()),
        parent.map(CommitParentRef::bare).into_iter().collect(),
        None,
        message,
        None,
        &CommitBounds::PUBLIC_V1,
    )
    .unwrap();
    let commit = encode_commit_object(
        &commit,
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::PUBLIC_V1,
        &CommitBounds::PUBLIC_V1,
        DurableOnly,
    )
    .unwrap();
    [data, commit]
}

struct Lab {
    dir: PrivateDir,
    service: Arc<Fixture>,
    offline: DailyKey,
}

impl Lab {
    async fn new() -> Self {
        let dir = PrivateDir::new();
        let service = Fixture::new(&dir);
        let account = dir.0.join("account");
        drop(control::directory(&account, true).unwrap().unwrap());
        *service.vault.confirm.lock().unwrap() = Some(Box::new(|_| true));
        service.memory.create().unwrap();
        let folder = dir.0.join("web");
        fs::create_dir(&folder).unwrap();
        Catalog::register(
            &account,
            &mut service.memory.store(),
            Directory::open(&folder).unwrap(),
            &["private"],
            &mut ChaCha20Rng::from_seed_u64(530),
        )
        .await
        .unwrap();
        let lab = Self {
            dir,
            service,
            offline: DailyKey::generate(Role::Governance).unwrap(),
        };
        lab.save(1).await;
        assert!(lab.keys().is_empty());
        lab
    }

    fn keys(&self) -> std::sync::MutexGuard<'_, BTreeMap<Lookup, DailyKey>> {
        self.service.signers.items.lock().unwrap()
    }

    fn request(&self, destination: Destination) -> publisher::Request {
        publisher::Request {
            folder: self.dir.0.join("web"),
            edition: 1,
            subtree: "blog".into(),
            destination,
            evidence: None,
        }
    }

    fn first(&self) -> publisher::Request {
        self.request(Destination::New {
            offline: self.offline.public(),
        })
    }

    fn reopen(&self, id: &CollectionId) -> publisher::Request {
        self.request(Destination::Reopen {
            collection: id.to_text(),
        })
    }

    fn prepare(&self, id: &CollectionId) -> publisher::Request {
        self.request(Destination::PrepareReplacement {
            collection: id.to_text(),
        })
    }

    fn discard(&self, id: &CollectionId) -> publisher::Request {
        self.request(Destination::DiscardReplacement {
            collection: id.to_text(),
        })
    }

    fn recover(&self, id: &CollectionId, endorsement: Approval) -> publisher::Request {
        self.request(Destination::Recover {
            collection: id.to_text(),
            endorsement,
        })
    }

    async fn save(&self, number: u8) {
        let account = self.dir.0.join("account");
        let folder = Directory::open(&self.dir.0.join("web")).unwrap();
        self.service.memory.recover().unwrap();
        let store = self.service.memory.store();
        let catalog = Catalog::open(&account, &store).await.unwrap();
        let history = catalog.history(&folder).unwrap();
        let parent = history.saved_base().map(|e| e.commit.clone());
        let objects = objects(parent, number, "private note");
        let save = history
            .propose([number; 16], number.into(), &objects[1])
            .unwrap();
        let changes = Catalog::prepare_save(&account, &store, &folder, &save)
            .await
            .unwrap();
        for object in objects {
            store
                .put_object(object.cid(), object.raw_bytes().into())
                .await
                .unwrap();
        }
        store.pin_object(&changes.pin).await.unwrap();
        for put in changes.puts {
            store
                .put_metadata(&put.namespace, &put.key, put.value)
                .await
                .unwrap();
        }
        store.flush().await.unwrap();
        self.service.memory.simulate_crash();
    }

    async fn run(
        &self,
        request: publisher::Request,
        tty: &mut impl Terminal,
    ) -> Result<Status, Error> {
        publisher_request(
            &self.dir.0.join("c"),
            self.service.command("status").target().unwrap(),
            request,
            tty,
            self.service.account(),
            &mut Interrupt::install().unwrap(),
        )
        .await
    }

    async fn approve(&self, request: publisher::Request) -> (Status, String) {
        let mut tty = Screen {
            input: ["yes", "y", "y"].map(String::from).into(),
            ..Screen::default()
        };
        let result = self.run(request, &mut tty).await.unwrap();
        (result, tty.text)
    }

    async fn refuse(&self, request: publisher::Request, failure: Failure) {
        let mut tty = Screen::default();
        let result = self.run(request, &mut tty).await;
        assert!(
            matches!(result, Err(Error::Storage(reason)) if reason == failure),
            "{result:?}"
        );
        assert!(tty.text.is_empty());
    }

    async fn install(&self) -> CollectionId {
        *self.service.signers.release.lock().unwrap() = Some(Release { cut: None });
        let (_, text) = self.approve(self.first()).await;
        destination(&text)
    }

    async fn proof(&self, id: &CollectionId) -> Proof {
        let raw = self
            .metadata(
                &MetadataNamespace::COLLECTION_POLICIES,
                id.as_canonical_bytes(),
            )
            .await;
        serde_json::from_slice(&raw).unwrap()
    }

    async fn metadata(&self, namespace: &MetadataNamespace, key: &[u8]) -> Arc<[u8]> {
        self.service.memory.recover().unwrap();
        let raw = self
            .service
            .memory
            .store()
            .get_metadata(namespace, key)
            .await
            .unwrap()
            .unwrap();
        self.service.memory.simulate_crash();
        raw
    }

    fn publisher(&self) -> (Lookup, Key) {
        let keys = self.keys();
        let key = keys.values().find(|k| k.role() == Role::Publisher).unwrap();
        (key.lookup(), key.public())
    }

    async fn assert_reserved(&self, lookup: Lookup, publisher: Key) {
        let row = self
            .metadata(
                &MetadataNamespace::from_static("publisher.keys.v1"),
                &publisher,
            )
            .await;
        assert!(row[0] == Role::Publisher as u8 && row[1..] == lookup);
    }

    fn lose_publisher(&self) {
        let mut items = self.keys();
        let before = items.len();
        items.retain(|_, key| key.role() != Role::Publisher);
        assert_eq!(items.len(), before - 1);
    }
}

fn destination(text: &str) -> CollectionId {
    v1::decode_collection_text(
        text.split_whitespace()
            .find(|part| part.starts_with("col-"))
            .unwrap(),
        DurableOnly,
    )
    .unwrap()
}

fn proposal(text: &str, epoch: u64) -> Authority {
    let cid = text
        .split_once("Policy: ")
        .unwrap()
        .1
        .split_whitespace()
        .next()
        .unwrap();
    Authority {
        collection: destination(text),
        epoch,
        policy: Cid::from_text_with_policy(cid, DurableOnly).unwrap(),
    }
}

#[tokio::test]
async fn first_consent_is_not_activation_and_the_binding_follows_the_selection_not_the_save() {
    let lab = Lab::new().await;
    let mut tty = Screen {
        input: [String::new()].into(),
        ..Screen::default()
    };
    assert!(matches!(
        lab.run(lab.first(), &mut tty).await,
        Err(Error::Storage(Failure::BindingDeclined))
    ));
    assert!(lab.keys().is_empty());
    let (result, text) = lab.approve(lab.first()).await;
    assert_eq!(result, Status::Prepared);
    for required in [
        "Account: user",
        "/web",
        "Edition 1",
        "blog/",
        "New collection",
        "Publisher",
        "either of two",
        "Offline:",
        "Audience: public",
        "No release signing",
        "[y/N]",
    ] {
        assert!(text.contains(required));
    }
    assert!(text.contains(&format!("{:x}", Sha256::digest(lab.offline.public()))));
    assert!(!text.contains("private note"));
    assert_eq!(lab.keys().len(), 2);
    let id = destination(&text);
    lab.refuse(lab.reopen(&id), Failure::Authority).await;
    lab.refuse(lab.discard(&id), Failure::Recovery).await;
    let mut request = lab.request(Destination::Existing {
        collection: id.to_text(),
    });
    request.evidence = Some(lab.proof(&id).await);
    *lab.service.signers.release.lock().unwrap() = Some(Release { cut: None });
    let (_, prompt) = lab.approve(request).await;
    assert!(prompt.contains("Existing authorized collection"));
    let (_, before) = lab.approve(lab.reopen(&id)).await;
    lab.save(2).await;
    let mut updated = lab.reopen(&id);
    updated.edition = 2;
    let (status, after) = lab.approve(updated).await;
    assert_eq!(status, Status::Reopened);
    assert_eq!(proposal(&before, 0), proposal(&after, 0));
    assert!(after.contains("Edition 2") && after.contains("Already bound"));
    assert_eq!(lab.keys().len(), 2);
    lab.refuse(lab.first(), Failure::PublisherConflict).await;
    let mut wrong = lab.reopen(&id);
    wrong.subtree = "photos".into();
    lab.refuse(wrong, Failure::PublisherConflict).await;
    let mut copied = lab.reopen(&id);
    copied.folder = lab.dir.0.join("copy");
    fs::create_dir(&copied.folder).unwrap();
    lab.refuse(copied, Failure::SavedSelection).await;
}

#[tokio::test]
async fn interruption_selects_the_old_or_whole_first_release_and_never_binds_twice() {
    for (cut, committed) in [
        (ProtectionCut::BeforeFlush, false),
        (ProtectionCut::AfterFlush, true),
    ] {
        let lab = Lab::new().await;
        *lab.service.signers.release.lock().unwrap() = Some(Release { cut: Some(cut) });
        let mut tty = Screen {
            input: ["y", "y", "y"].map(String::from).into(),
            ..Screen::default()
        };
        assert!(matches!(
            lab.run(lab.first(), &mut tty).await,
            Err(Error::Storage(Failure::UnknownOutcome))
        ));
        let id = destination(&tty.text);
        lab.service.memory.recover().unwrap();
        let store = lab.service.memory.store();
        let commit = objects(None, 1, "");
        assert_eq!(
            store.is_object_durable(commit[1].cid()).await.unwrap(),
            committed
        );
        assert_eq!(store.is_pinned(commit[1].cid()).await.unwrap(), committed);
        assert_eq!(
            store
                .is_metadata_durable(
                    &MetadataNamespace::COLLECTION_HEADS,
                    id.as_canonical_bytes()
                )
                .await
                .unwrap(),
            committed
        );
        lab.service.memory.simulate_crash();
        if committed {
            assert_eq!(lab.approve(lab.reopen(&id)).await.0, Status::Reopened);
        } else {
            lab.refuse(lab.reopen(&id), Failure::Authority).await;
        }
        assert_eq!(lab.keys().len(), 2);
    }
}

#[tokio::test]
async fn either_previous_governor_can_replace_only_the_lost_publisher() {
    for external in [true, false] {
        let lab = Lab::new().await;
        let id = lab.install().await;
        let original = lab.proof(&id).await;
        lab.lose_publisher();
        lab.refuse(lab.reopen(&id), Failure::Missing).await;
        let (status, notice) = lab.approve(lab.prepare(&id)).await;
        assert_eq!(status, Status::AwaitingEndorsement);
        lab.refuse(lab.prepare(&id), Failure::Recovery).await;
        let approval = if external {
            let certificate = lab
                .offline
                .endorse(&lab.offline.public(), proposal(&notice, 1))
                .unwrap()
                .encode(DurableOnly)
                .unwrap();
            let mut invalid = certificate.clone();
            *invalid.last_mut().unwrap() ^= 1;
            lab.refuse(
                lab.recover(&id, Approval::Detached(invalid)),
                Failure::Recovery,
            )
            .await;
            assert!(lab.proof(&id).await == original);
            Approval::Detached(certificate)
        } else {
            Approval::Daily
        };
        let (status, review) = lab.approve(lab.recover(&id, approval)).await;
        assert_eq!(status, Status::Recovered);
        assert_eq!(destination(&review), id);
        let (status, reopened) = lab.approve(lab.reopen(&id)).await;
        assert_eq!(status, Status::Reopened);
        assert!(reopened.contains("Epoch 1"));
        assert_eq!(proposal(&reopened, 1), proposal(&notice, 1));
        let mut stale = lab.reopen(&id);
        stale.evidence = Some(original);
        lab.refuse(stale, Failure::Rollback).await;
        assert_eq!(lab.keys().len(), 2);
    }
}

#[tokio::test]
async fn interrupted_replacement_insert_allows_a_fresh_proposal_for_the_same_collection() {
    for (error, failure) in [
        (None, Failure::UnknownOutcome),
        (None, Failure::Cancelled),
        (Some(ProtectionError::Locked), Failure::Locked),
        (Some(ProtectionError::Unavailable), Failure::Unavailable),
    ] {
        let lab = Lab::new().await;
        let id = lab.install().await;
        lab.lose_publisher();
        if failure == Failure::UnknownOutcome {
            lab.service.memory.inject_cut(ProtectionCut::AfterFlush);
        }
        *lab.service.signers.insert_error.lock().unwrap() = error;
        let mut tty = Screen::answers(&["yes", "no"]);
        assert!(matches!(
            lab.run(lab.prepare(&id), &mut tty).await,
            Err(Error::Storage(reason)) if reason == failure
        ));
        assert_eq!(
            tty.text.contains("reopen the saved vault"),
            failure == Failure::Cancelled
        );
        if failure == Failure::Cancelled {
            // The vault may still contain the item despite the cancelled save.
            let (lookup, publisher) = lab.publisher();
            lab.assert_reserved(lookup, publisher).await;
        } else {
            assert_eq!(lab.keys().len(), 1);
        }
        lab.refuse(lab.discard(&id), Failure::Recovery).await;
        let (status, notice) = lab.approve(lab.prepare(&id)).await;
        assert_eq!(status, Status::AwaitingEndorsement);
        let target = proposal(&notice, 1);
        assert_ne!(target, proposal(&tty.text, 1));
        let approval = if error.is_none() {
            Approval::Daily
        } else {
            let certificate = lab
                .offline
                .endorse(&lab.offline.public(), target.clone())
                .unwrap();
            Approval::Detached(certificate.encode(DurableOnly).unwrap())
        };
        assert_eq!(
            lab.approve(lab.recover(&id, approval)).await.0,
            Status::Recovered
        );
        let (status, reopened) = lab.approve(lab.reopen(&id)).await;
        assert_eq!(status, Status::Reopened);
        assert_eq!(proposal(&reopened, 1), target);
    }
}

#[tokio::test]
async fn a_lost_replacement_requires_verified_absence_and_confirmed_discard_before_retry() {
    let lab = Lab::new().await;
    let id = lab.install().await;
    lab.lose_publisher();
    let (_, notice) = lab.approve(lab.prepare(&id)).await;
    let (lookup, publisher) = lab.publisher();
    lab.lose_publisher();
    lab.refuse(lab.recover(&id, Approval::Daily), Failure::Missing)
        .await;
    lab.refuse(lab.prepare(&id), Failure::Recovery).await;
    for (error, failure) in [
        (ProtectionError::Locked, Failure::Locked),
        (ProtectionError::Unavailable, Failure::Unavailable),
        (ProtectionError::Denied, Failure::Denied),
        (ProtectionError::IncompleteCreation, Failure::Missing),
    ] {
        *lab.service.signers.lookup_error.lock().unwrap() = Some((lookup, error));
        lab.refuse(lab.discard(&id), failure).await;
    }
    *lab.service.signers.lookup_error.lock().unwrap() = None;
    let mut tty = Screen::answers(&["yes"]);
    assert_eq!(
        lab.run(lab.discard(&id), &mut tty).await.unwrap(),
        Status::Discarded
    );
    assert_eq!(proposal(&tty.text, 1), proposal(&notice, 1));
    lab.assert_reserved(lookup, publisher).await;
    let (status, fresh) = lab.approve(lab.prepare(&id)).await;
    assert_eq!(status, Status::AwaitingEndorsement);
    assert_ne!(proposal(&fresh, 1), proposal(&notice, 1));
    assert_eq!(
        lab.approve(lab.recover(&id, Approval::Daily)).await.0,
        Status::Recovered
    );
    let (status, reopened) = lab.approve(lab.reopen(&id)).await;
    assert_eq!(status, Status::Reopened);
    assert_eq!(proposal(&reopened, 1), proposal(&fresh, 1));
}

#[tokio::test]
async fn discarding_a_present_replacement_requires_consent_and_keeps_the_key_and_reservation() {
    let lab = Lab::new().await;
    let id = lab.install().await;
    let original = lab.proof(&id).await;
    lab.lose_publisher();
    let (_, notice) = lab.approve(lab.prepare(&id)).await;
    let (lookup, publisher) = lab.publisher();
    let mut decline = Screen::answers(&[""]);
    assert!(matches!(
        lab.run(lab.discard(&id), &mut decline).await,
        Err(Error::Storage(Failure::BindingDeclined))
    ));
    assert!(
        decline
            .text
            .contains("Discard this pending replacement? [y/N]")
    );
    assert!(decline.text.contains("Epoch 1"));
    assert!(
        decline
            .text
            .contains(&format!("{:x}", Sha256::digest(publisher)))
    );
    assert_eq!(proposal(&decline.text, 1), proposal(&notice, 1));
    lab.refuse(lab.prepare(&id), Failure::Recovery).await;

    let root = lab.dir.0.join("c");
    let commands = async {
        let mut confirm = Screen::answers(&["y"]);
        assert_eq!(
            lab.run(lab.discard(&id), &mut confirm).await.unwrap(),
            Status::Discarded
        );
        assert_eq!(confirm.text, decline.text);
        stop(&root).await;
    };
    timeout(WAIT, async {
        tokio::join!(biased; host(&root, lab.service.account()), commands);
    })
    .await
    .unwrap();
    lab.refuse(lab.recover(&id, Approval::Daily), Failure::Recovery)
        .await;
    lab.refuse(lab.discard(&id), Failure::Recovery).await;
    assert!(lab.proof(&id).await == original);
    assert!(
        lab.keys()
            .get(&lookup)
            .is_some_and(|key| key.public() == publisher)
    );
    lab.assert_reserved(lookup, publisher).await;
}

fn rotate_offline(
    id: &CollectionId,
    proof: &Proof,
    governor: &DailyKey,
    old_offline: Key,
    new_offline: Key,
) -> Proof {
    let (previous, mut policy) =
        v1::Policy::decode_genesis(id, &proof.genesis, DurableOnly).unwrap();
    policy.epoch = 1;
    policy.minimum = 1;
    policy.linkage = v1::Linkage::Successor {
        collection: id.clone(),
        previous,
    };
    let daily = policy
        .governance
        .keys
        .into_iter()
        .find(|key| *key != old_offline)
        .unwrap();
    let mut keys = vec![daily, new_offline];
    keys.sort_unstable();
    policy.governance.keys = keys;
    let encoded = policy.encode(DurableOnly).unwrap();
    let authority = Authority {
        collection: id.clone(),
        epoch: 1,
        policy: encoded.cid().clone(),
    };
    let endorsement = governor.endorse(&governor.public(), authority).unwrap();
    let mut next = proof.clone();
    next.epochs.push(vec![Successor {
        policy: encoded.raw_bytes().to_vec(),
        endorsement: endorsement.encode(DurableOnly).unwrap(),
    }]);
    next
}

#[tokio::test]
async fn reopening_with_rotated_offline_governor_advances_policy_and_keeps_recovery_working() {
    let lab = Lab::new().await;
    let id = lab.install().await;
    let genesis = lab.proof(&id).await;
    let next_offline = DailyKey::generate(Role::Governance).unwrap();
    let rotated = rotate_offline(
        &id,
        &genesis,
        &lab.offline,
        lab.offline.public(),
        next_offline.public(),
    );
    let old_fp = format!("{:x}", Sha256::digest(lab.offline.public()));
    let new_fp = format!("{:x}", Sha256::digest(next_offline.public()));

    let mut request = lab.reopen(&id);
    request.evidence = Some(rotated);
    let (status, first) = lab.approve(request).await;
    assert_eq!(status, Status::Reopened);
    assert!(first.contains("Epoch 1"));
    assert!(first.contains(&new_fp));
    assert!(!first.contains(&old_fp));

    let (status, again) = lab.approve(lab.reopen(&id)).await;
    assert_eq!(status, Status::Reopened);
    assert!(again.contains("Epoch 1"));
    assert!(again.contains(&new_fp));

    let mut stale = lab.reopen(&id);
    stale.evidence = Some(genesis);
    lab.refuse(stale, Failure::Rollback).await;

    lab.lose_publisher();
    let (status, notice) = lab
        .approve(lab.request(Destination::PrepareReplacement {
            collection: id.to_text(),
        }))
        .await;
    assert_eq!(status, Status::AwaitingEndorsement);
    let target = proposal(&notice, 2);
    let old_cert = lab
        .offline
        .endorse(&lab.offline.public(), target.clone())
        .unwrap()
        .encode(DurableOnly)
        .unwrap();
    lab.refuse(
        lab.request(Destination::Recover {
            collection: id.to_text(),
            endorsement: Approval::Detached(old_cert),
        }),
        Failure::Recovery,
    )
    .await;
    let new_cert = next_offline
        .endorse(&next_offline.public(), target.clone())
        .unwrap()
        .encode(DurableOnly)
        .unwrap();
    let (status, _) = lab
        .approve(lab.request(Destination::Recover {
            collection: id.to_text(),
            endorsement: Approval::Detached(new_cert),
        }))
        .await;
    assert_eq!(status, Status::Recovered);
    let (status, reopened) = lab.approve(lab.reopen(&id)).await;
    assert_eq!(status, Status::Reopened);
    assert!(reopened.contains("Epoch 2"));
    assert!(reopened.contains(&new_fp));
    assert_eq!(proposal(&reopened, 2), target);
}

#[tokio::test]
async fn externally_endorsed_replacement_chain_does_not_wedge_reopen_or_future_recovery() {
    for via_recover in [false, true] {
        let lab = Lab::new().await;
        let id = lab.install().await;
        let genesis = lab.proof(&id).await;
        lab.lose_publisher();
        let (status, notice) = lab
            .approve(lab.request(Destination::PrepareReplacement {
                collection: id.to_text(),
            }))
            .await;
        assert_eq!(status, Status::AwaitingEndorsement);
        let prepared = lab
            .keys()
            .values()
            .find(|key| key.role() == Role::Publisher)
            .unwrap()
            .public();
        let step = successor(&id, &genesis, &lab.offline, prepared, 1);
        let mut endorsed = genesis.clone();
        endorsed.epochs.push(vec![step.clone()]);
        let prepared_fp = format!("{:x}", Sha256::digest(prepared));

        if via_recover {
            let mut recover = lab.request(Destination::Recover {
                collection: id.to_text(),
                endorsement: Approval::Detached(step.endorsement),
            });
            recover.evidence = Some(endorsed);
            lab.refuse(recover, Failure::Recovery).await;
        } else {
            let mut reopen = lab.reopen(&id);
            reopen.evidence = Some(endorsed);
            let (status, text) = lab.approve(reopen).await;
            assert_eq!(status, Status::Reopened);
            assert!(text.contains("Epoch 1"));
            assert!(text.contains(&prepared_fp));
            assert_eq!(proposal(&text, 1), proposal(&notice, 1));
        }

        let (status, reopened) = lab.approve(lab.reopen(&id)).await;
        assert_eq!(status, Status::Reopened);
        assert!(reopened.contains("Epoch 1"));
        assert!(reopened.contains(&prepared_fp));
        assert_eq!(proposal(&reopened, 1), proposal(&notice, 1));

        // Satisfied pending replacement was cleared, so a later loss recovers at epoch 2.
        lab.lose_publisher();
        let (status, second) = lab
            .approve(lab.request(Destination::PrepareReplacement {
                collection: id.to_text(),
            }))
            .await;
        assert_eq!(status, Status::AwaitingEndorsement);
        let (status, _) = lab
            .approve(lab.request(Destination::Recover {
                collection: id.to_text(),
                endorsement: Approval::Daily,
            }))
            .await;
        assert_eq!(status, Status::Recovered);
        let (status, final_open) = lab.approve(lab.reopen(&id)).await;
        assert_eq!(status, Status::Reopened);
        assert!(final_open.contains("Epoch 2"));
        assert_eq!(proposal(&final_open, 2), proposal(&second, 2));
    }

    // Rotating the offline governor while a replacement is pending supersedes that
    // stale epoch-1 replacement so recovery can be prepared cleanly at epoch 2.
    let lab = Lab::new().await;
    let id = lab.install().await;
    let genesis = lab.proof(&id).await;
    lab.lose_publisher();
    assert_eq!(
        lab.approve(lab.request(Destination::PrepareReplacement {
            collection: id.to_text(),
        }))
        .await
        .0,
        Status::AwaitingEndorsement
    );
    let next_offline = DailyKey::generate(Role::Governance).unwrap();
    let rotated = rotate_offline(
        &id,
        &genesis,
        &lab.offline,
        lab.offline.public(),
        next_offline.public(),
    );
    let mut recover = lab.request(Destination::Recover {
        collection: id.to_text(),
        endorsement: Approval::Daily,
    });
    recover.evidence = Some(rotated);
    lab.refuse(recover, Failure::Recovery).await;

    let (status, notice) = lab
        .approve(lab.request(Destination::PrepareReplacement {
            collection: id.to_text(),
        }))
        .await;
    assert_eq!(status, Status::AwaitingEndorsement);
    let cert = next_offline
        .endorse(&next_offline.public(), proposal(&notice, 2))
        .unwrap()
        .encode(DurableOnly)
        .unwrap();
    assert_eq!(
        lab.approve(lab.request(Destination::Recover {
            collection: id.to_text(),
            endorsement: Approval::Detached(cert),
        }))
        .await
        .0,
        Status::Recovered
    );
    let (status, reopened) = lab.approve(lab.reopen(&id)).await;
    assert_eq!(status, Status::Reopened);
    assert!(reopened.contains("Epoch 2"));
    assert_eq!(proposal(&reopened, 2), proposal(&notice, 2));
}

fn successor(
    id: &CollectionId,
    proof: &Proof,
    governor: &DailyKey,
    publisher: Key,
    minimum: u64,
) -> Successor {
    let (previous, mut policy) =
        v1::Policy::decode_genesis(id, &proof.genesis, DurableOnly).unwrap();
    policy.epoch = 1;
    policy.minimum = minimum;
    policy.linkage = v1::Linkage::Successor {
        collection: id.clone(),
        previous,
    };
    policy.publishers.keys = vec![publisher];
    let encoded = policy.encode(DurableOnly).unwrap();
    let authority = Authority {
        collection: id.clone(),
        epoch: 1,
        policy: encoded.cid().clone(),
    };
    let endorsement = governor.endorse(&governor.public(), authority).unwrap();
    Successor {
        policy: encoded.raw_bytes().to_vec(),
        endorsement: endorsement.encode(DurableOnly).unwrap(),
    }
}

#[tokio::test]
async fn only_verified_evidence_can_revoke_and_conflicting_authority_stays_frozen_after_restart() {
    let lab = Lab::new().await;
    let id = lab.install().await;
    let genesis = lab.proof(&id).await;
    let offer = |steps: Vec<Successor>| {
        let mut request = lab.reopen(&id);
        let mut proof = genesis.clone();
        proof.epochs.push(steps);
        request.evidence = Some(proof);
        request
    };
    let other = DailyKey::generate(Role::Publisher).unwrap();
    let revoke = successor(&id, &genesis, &lab.offline, other.public(), 1);
    let mut altered = revoke.clone();
    *altered.policy.last_mut().unwrap() ^= 1;
    lab.refuse(offer(vec![altered]), Failure::Policy).await;
    assert_eq!(lab.approve(lab.reopen(&id)).await.0, Status::Reopened);
    lab.refuse(offer(vec![revoke]), Failure::Authority).await;
    lab.refuse(lab.reopen(&id), Failure::Authority).await;
    let mut old = lab.reopen(&id);
    old.evidence = Some(genesis.clone());
    lab.refuse(old, Failure::Rollback).await;

    let rival = {
        let keys = lab.keys();
        let daily = keys
            .values()
            .find(|key| key.role() == Role::Governance)
            .unwrap();
        successor(&id, &genesis, daily, other.public(), 2)
    };
    lab.refuse(offer(vec![rival]), Failure::Disputed).await;
    lab.refuse(lab.reopen(&id), Failure::Disputed).await;
    lab.refuse(
        lab.request(Destination::PrepareReplacement {
            collection: id.to_text(),
        }),
        Failure::Disputed,
    )
    .await;
    assert_eq!(lab.keys().len(), 2);
}

#[tokio::test]
async fn supplied_genesis_needs_the_single_author_profile_and_both_exact_daily_roles() {
    let lab = Lab::new().await;
    let id = destination(&lab.approve(lab.first()).await.1);
    let proof = lab.proof(&id).await;
    let (_, mut policy) = v1::Policy::decode_genesis(&id, &proof.genesis, DurableOnly).unwrap();
    let offer = |policy: &v1::Policy| {
        let genesis = policy.encode(DurableOnly).unwrap().raw_bytes().to_vec();
        let collection = v1::collection_id(&genesis, DurableOnly).unwrap().to_text();
        let mut request = lab.request(Destination::Existing { collection });
        request.evidence = Some(Proof {
            genesis,
            epochs: Vec::new(),
        });
        request
    };
    policy.linkage = v1::Linkage::Genesis([9; 32]);
    policy.governance.threshold = 2;
    lab.refuse(offer(&policy), Failure::Authority).await;
    policy.governance.threshold = 1;
    let mut wrong = policy.clone();
    wrong.publishers.keys[0] = lab.offline.public();
    lab.refuse(offer(&wrong), Failure::Policy).await;
    *lab.service.signers.release.lock().unwrap() = Some(Release { cut: None });
    let (_, text) = lab.approve(offer(&policy)).await;
    let existing = destination(&text);
    assert_ne!(existing, id);
    assert_eq!(lab.approve(lab.reopen(&existing)).await.0, Status::Reopened);
    assert_eq!(lab.keys().len(), 2);
    lab.service.memory.recover().unwrap();
    let store = lab.service.memory.store();
    let name = existing.as_canonical_bytes();
    let mut head = store
        .get_metadata(&MetadataNamespace::COLLECTION_HEADS, name)
        .await
        .unwrap()
        .unwrap()
        .to_vec();
    *head.last_mut().unwrap() ^= 1;
    store
        .put_metadata(&MetadataNamespace::COLLECTION_HEADS, name, head.into())
        .await
        .unwrap();
    store.flush().await.unwrap();
    lab.service.memory.simulate_crash();
    lab.refuse(lab.reopen(&existing), Failure::Policy).await;
}

#[tokio::test]
async fn bindings_need_local_authority_not_a_link_a_policy_or_another_account() {
    let lab = Lab::new().await;
    let unattended = lab.service.command("status");
    assert!(matches!(
        publisher_identity(
            &lab.dir.0.join("c"),
            &unattended,
            lab.first(),
            &mut Interrupt::install().unwrap()
        )
        .await,
        Err(Error::Storage(Failure::PublisherTerminal))
    ));
    lab.refuse(
        lab.request(Destination::New { offline: [0; 32] }),
        Failure::Policy,
    )
    .await;
    for bad in ["../blog", "/blog", "blog/", "private/hidden"] {
        let mut request = lab.first();
        request.subtree = bad.into();
        lab.refuse(request, Failure::SavedSelection).await;
    }
    let mut request = lab.first();
    request.edition = 2;
    lab.refuse(request, Failure::SavedSelection).await;
    assert!(lab.keys().is_empty());
    let id = lab.install().await;
    let other = Lab::new().await;
    let mut offer = other.request(Destination::Existing {
        collection: id.to_text(),
    });
    offer.evidence = Some(lab.proof(&id).await);
    other.refuse(offer, Failure::Authority).await;
    other.refuse(other.reopen(&id), Failure::Authority).await;
    assert!(other.keys().is_empty());

    let other_id = other.install().await;
    lab.refuse(
        lab.request(Destination::Existing {
            collection: other_id.to_text(),
        }),
        Failure::PublisherConflict,
    )
    .await;
    for (error, failure) in [
        (ProtectionError::Locked, Failure::Locked),
        (ProtectionError::Unavailable, Failure::Unavailable),
        (ProtectionError::Denied, Failure::Denied),
    ] {
        *lab.service.signers.access.lock().unwrap() = Some(error);
        lab.refuse(lab.reopen(&id), failure).await;
        lab.refuse(
            lab.request(Destination::PrepareReplacement {
                collection: id.to_text(),
            }),
            failure,
        )
        .await;
    }
    *lab.service.signers.access.lock().unwrap() = None;
    {
        let mut items = lab.keys();
        let signer = items
            .values_mut()
            .find(|key| key.role() == Role::Publisher)
            .unwrap();
        *signer = DailyKey::generate(Role::Publisher).unwrap();
    }
    lab.refuse(lab.reopen(&id), Failure::Denied).await;
    assert_eq!(lab.keys().len(), 2);
}

#[tokio::test]
async fn interrupted_key_creation_and_access_loss_during_review_cannot_activate_a_binding() {
    let lab = Lab::new().await;
    let mut tty = Screen {
        input: ["y", "no"].map(String::from).into(),
        ..Screen::default()
    };
    assert!(matches!(
        lab.run(lab.first(), &mut tty).await,
        Err(Error::Storage(Failure::Cancelled))
    ));
    let id = destination(&tty.text);
    lab.refuse(lab.reopen(&id), Failure::Authority).await;
    lab.refuse(
        lab.request(Destination::Existing {
            collection: id.to_text(),
        }),
        Failure::Missing,
    )
    .await;
    assert_eq!(lab.keys().len(), 1);

    struct Relock(Arc<Signers>);
    impl Terminal for Relock {
        async fn ask(&mut self, _: &str) -> Result<String, Error> {
            *self.0.access.lock().unwrap() = Some(ProtectionError::Locked);
            Ok("yes".into())
        }
    }
    let lab = Lab::new().await;
    let id = destination(&lab.approve(lab.first()).await.1);
    let existing = lab.request(Destination::Existing {
        collection: id.to_text(),
    });
    let mut relock = Relock(lab.service.signers.clone());
    assert!(matches!(
        lab.run(existing, &mut relock).await,
        Err(Error::Storage(Failure::Locked))
    ));
    *lab.service.signers.access.lock().unwrap() = None;
    lab.refuse(lab.reopen(&id), Failure::Authority).await;
}

#[tokio::test]
async fn attached_first_use_is_exclusive_disconnect_cancels_and_only_the_owner_has_keys() {
    struct Pause(Option<oneshot::Sender<()>>);
    impl Terminal for Pause {
        async fn ask(&mut self, _: &str) -> Result<String, Error> {
            self.0.take().unwrap().send(()).unwrap();
            std::future::pending().await
        }
    }
    let lab = Lab::new().await;
    let root = lab.dir.0.join("c");
    let client = Fixture::new(&lab.dir);
    let commands = async {
        let (pause, ready) = oneshot::channel();
        let mut tty = Pause(Some(pause));
        tokio::select! {
            _ = lab.run(lab.first(), &mut tty) => panic!("accepted without confirmation"),
            () = async {
                ready.await.unwrap();
                lab.refuse(lab.first(), Failure::Busy).await;
                assert!(lab.keys().is_empty());
            } => {}
        }
        while status(&root).await.storage {
            tokio::task::yield_now().await;
        }
        assert!(lab.keys().is_empty());
        let mut tty = Screen {
            input: ["yes", "yes", "yes"].map(String::from).into(),
            ..Screen::default()
        };
        let result = publisher_request(
            &root,
            client.command("status").target().unwrap(),
            lab.first(),
            &mut tty,
            client.account(),
            &mut Interrupt::install().unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(result, Status::Prepared);
        assert_eq!(tty.text.matches("reopen the saved vault").count(), 2);
        assert_eq!(lab.keys().len(), 2);
        assert_eq!(client.opens.load(Ordering::SeqCst), 0);
        assert!(client.signers.items.lock().unwrap().is_empty());
        let current = status(&root).await;
        assert!(current.host && current.storage && current.readers.joined.is_empty());
        assert!(!current.shares.occupied());
        stop(&root).await;
        let after = status(&root).await;
        assert!(!after.host && !after.storage);
    };
    timeout(WAIT, async {
        tokio::join!(biased; host(&root, lab.service.account()), commands);
    })
    .await
    .unwrap();
}
