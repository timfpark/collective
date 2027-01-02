//! A private pair of Unix sockets per connection. The other end speaks
//! both bus and Secret Service messages; no desktop, daemon or vault needed.

use std::collections::HashMap;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::sync::Mutex;

use async_io::block_on;
use collective_storage::ProtectionError::*;
use collective_storage::{
    CheckpointId, LookupToken, MetadataNamespace, RecordContext, RecordKey, RecordPurpose,
    SealedInventory, StoreRecord,
};
use futures_lite::{StreamExt, future};
use rustix::process::geteuid;
use serde::Serialize;
use zbus::connection::Builder;
use zbus::zvariant::{OwnedObjectPath, OwnedValue, Type, Value};
use zbus::{Connection, Message, MessageStream};
use zeroize::Zeroizing;

use super::bus::{COLLECTION, ROOT, SERVICE};
use super::transfer::{Cipher, Exchange};
use super::*;

const VAULT: &str = "/org/freedesktop/secrets/collection/local";
const EXECUTABLE: &str = "/usr/bin/keepassxc";
const OWNER: &str = ":1.42";
const DBUS: &str = "org.freedesktop.DBus";
const PROMPT: &str = "/org/freedesktop/secrets/prompt/request";

fn enrollment() -> LinuxEnrollment {
    LinuxEnrollment {
        bus_address: "unix:path=/run/user/1000/bus".into(),
        executable: EXECUTABLE.into(),
        collection_path: VAULT.into(),
        collection_label: "Local vault".into(),
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
enum Fault {
    #[default]
    None,
    NonDumpableNative,
    WrongUser,
    WrongExecutable,
    DeletedExecutable,
    NewOwner,
    WrongLabel,
    OtherCollection,
    Session,
    Plain,
    Locked,
    ItemLocked,
    AllowOnce,
    Denied,
    CancelPrompt,
    CancelSave,
    Substitute,
    Duplicate,
    WrongSession,
    IgnoreDelete,
    Relocked,
    ItemChanged,
}

type Attributes = HashMap<String, String>;
type Secret = (OwnedObjectPath, Vec<u8>, Vec<u8>, String);

struct Entry {
    path: OwnedObjectPath,
    attributes: Attributes,
    key: Zeroizing<Vec<u8>>,
}

#[derive(Default)]
struct State {
    fault: Fault,
    connections: usize,
    sessions: usize,
    prompts: usize,
    items: Vec<Entry>,
    changes: Vec<VaultChange>,
    reads: usize,
    checks: usize,
    lose_service_at: usize,
    confirmed_at: Option<usize>,
}

#[derive(Clone, Default)]
struct Double(Arc<Mutex<State>>);

impl Double {
    fn fault(&self, fault: Fault) {
        self.0.lock().unwrap().fault = fault;
    }

    fn provider(&self, interactive: bool) -> Result<LinuxSecretService, LinuxCustodyError> {
        let state = self.0.clone();
        let confirm: Box<Confirm> = Box::new(move |change| {
            let mut state = state.lock().unwrap();
            state.changes.push(change);
            if change == VaultChange::Created {
                state.confirmed_at = Some(state.connections);
            }
            match state.fault {
                Fault::CancelSave => return Err(Cancelled.into()),
                Fault::Substitute => state.items.last_mut().unwrap().key[0] ^= 1,
                _ => {}
            }
            Ok(())
        });
        LinuxSecretService::connect(
            enrollment(),
            Arc::new(self.clone()),
            interactive.then_some(confirm),
        )
    }
}

impl login::Login for Double {
    fn process(&self, pid: u32, _enrollment: &LinuxEnrollment) -> Access<login::OwnerProcess> {
        assert_eq!(pid, 73);
        Ok(match self.0.lock().unwrap().fault {
            Fault::WrongExecutable => login::OwnerProcess::Executable("/other/keepassxc".into()),
            Fault::DeletedExecutable => {
                login::OwnerProcess::Executable("/usr/bin/keepassxc (deleted)".into())
            }
            Fault::NonDumpableNative => {
                login::OwnerProcess::NonDumpable(login::NonDumpableProcess {
                    comm: "keepassxc".into(),
                    uids: [geteuid().as_raw(); 4],
                    ns_pids: Some(vec![pid]),
                    argv0: b"keepassxc".to_vec(),
                    resolved_argv0: None,
                    cgroup: "0::/user.slice/user-1000.slice/app.slice/app-org.keepassxc.KeePassXC.scope\n".into(),
                    enrolled_installed: true,
                })
            }
            _ => login::OwnerProcess::Executable(EXECUTABLE.into()),
        })
    }

    fn connect(&self, socket: &Path) -> Access<Connection> {
        assert_eq!(socket, Path::new("/run/user/1000/bus"));
        let (client, server) = UnixStream::pair().unwrap();
        let (client, server) = block_on(future::zip(
            Builder::async_io_unix_stream(client).p2p().build(),
            Builder::async_io_unix_stream(server)
                .p2p()
                .server("0123456789abcdef0123456789abcdef")
                .unwrap()
                .build(),
        ));
        let server = server.unwrap();
        let mut requests = MessageStream::from(&server);
        let number = {
            let mut state = self.0.lock().unwrap();
            state.connections += 1;
            state.connections
        };
        let state = self.0.clone();
        std::thread::spawn(move || {
            block_on(async move {
                let mut peer = Peer {
                    number,
                    session: None,
                    pending: None,
                };
                while let Some(Ok(request)) = requests.next().await {
                    let replies = peer.answer(&mut state.lock().unwrap(), &request);
                    for reply in replies {
                        if server.send(&reply).await.is_err() {
                            return;
                        }
                    }
                }
            })
        });
        Ok(client.unwrap())
    }
}

struct Peer {
    number: usize,
    session: Option<(OwnedObjectPath, Cipher)>,
    pending: Option<Change>,
}

enum Change {
    Add(Entry),
    Remove(OwnedObjectPath),
    Authorize(Vec<OwnedObjectPath>),
}

fn path(value: &str) -> OwnedObjectPath {
    value.try_into().unwrap()
}

fn reply(request: &Message, body: impl Serialize + Type) -> Message {
    let header = request.header();
    Message::method_return(&header)
        .unwrap()
        .sender(header.destination().unwrap().as_str())
        .unwrap()
        .build(&body)
        .unwrap()
}

fn no_plain_key(message: &Message, key: &[u8]) {
    assert!(
        !message
            .data()
            .bytes()
            .windows(key.len())
            .any(|part| part == key)
    );
}

impl Peer {
    fn answer(&mut self, state: &mut State, request: &Message) -> Vec<Message> {
        let header = request.header();
        let method = header.member().unwrap().as_str();
        let target = header.path().unwrap().as_str();
        let interface = header.interface().unwrap().as_str();
        let destination = header.destination().unwrap().as_str();
        let body = request.body();
        if interface == DBUS {
            assert_eq!(destination, DBUS);
            return vec![match method {
                "GetNameOwner" => {
                    assert_eq!(
                        body.deserialize::<&str>().unwrap(),
                        "org.freedesktop.secrets"
                    );
                    reply(
                        request,
                        if state.fault == Fault::NewOwner {
                            ":1.99"
                        } else {
                            OWNER
                        },
                    )
                }
                "GetConnectionUnixUser" | "GetConnectionUnixProcessID" => {
                    assert_eq!(body.deserialize::<&str>().unwrap(), OWNER);
                    let uid = geteuid().as_raw() ^ u32::from(state.fault == Fault::WrongUser);
                    reply(
                        request,
                        if method == "GetConnectionUnixUser" {
                            uid
                        } else {
                            73
                        },
                    )
                }
                _ => panic!("unexpected bus method"),
            }];
        }
        assert_eq!(destination, OWNER);
        let response = match method {
            "Get" => {
                let (kind, property): (&str, &str) = body.deserialize().unwrap();
                let value = match (kind, property) {
                    (SERVICE, "Collections") => {
                        let other = "/org/freedesktop/secrets/collection/other";
                        Value::from(vec![path(if state.fault == Fault::OtherCollection {
                            other
                        } else {
                            VAULT
                        })])
                    }
                    (COLLECTION, "Label") => Value::from(if state.fault == Fault::WrongLabel {
                        "Other"
                    } else {
                        "Local vault"
                    }),
                    (COLLECTION, "Locked") => Value::from(state.fault == Fault::Locked),
                    ("org.freedesktop.Secret.Item", "Locked") => {
                        if state.fault == Fault::Denied {
                            return vec![
                                Message::error(&header, "org.freedesktop.DBus.Error.AccessDenied")
                                    .unwrap()
                                    .sender(OWNER)
                                    .unwrap()
                                    .build(&"sensitive provider diagnostic")
                                    .unwrap(),
                            ];
                        }
                        state.checks += 1;
                        if state.checks == state.lose_service_at {
                            state.fault = Fault::NewOwner;
                        }
                        let response =
                            reply(request, Value::from(state.fault == Fault::ItemLocked));
                        if state.fault == Fault::Relocked {
                            let signal = Message::signal(ROOT, SERVICE, "CollectionChanged")
                                .unwrap()
                                .sender(OWNER)
                                .unwrap()
                                .build(&path(VAULT))
                                .unwrap();
                            return vec![signal, response];
                        }
                        if state.fault == Fault::ItemChanged {
                            let signal = Message::signal(VAULT, COLLECTION, "ItemChanged")
                                .unwrap()
                                .sender(OWNER)
                                .unwrap()
                                .build(&path(target))
                                .unwrap();
                            return vec![signal, response];
                        }
                        return vec![response];
                    }
                    ("org.freedesktop.Secret.Item", "Label") => Value::from("Collective"),
                    ("org.freedesktop.Secret.Item", "Attributes") => {
                        let entry = state
                            .items
                            .iter()
                            .find(|e| e.path.as_str() == target)
                            .unwrap();
                        Value::from(entry.attributes.clone())
                    }
                    _ => panic!("unexpected property"),
                };
                reply(request, value)
            }
            "ReadAlias" => {
                assert_eq!(body.deserialize::<&str>().unwrap(), "session");
                reply(
                    request,
                    path(if state.fault == Fault::Session {
                        VAULT
                    } else {
                        "/"
                    }),
                )
            }
            "OpenSession" => {
                let (algorithm, input): (&str, OwnedValue) = body.deserialize().unwrap();
                assert_eq!(algorithm, "dh-ietf1024-sha256-aes128-cbc-pkcs7");
                assert!(self.session.is_none());
                state.sessions += 1;
                let session = path(&format!("{ROOT}/session/s{}", state.sessions));
                let output = if state.fault == Fault::Plain {
                    Value::from("")
                } else {
                    let exchange = Exchange::new().unwrap();
                    let public = exchange.public();
                    let cipher = exchange
                        .finish(&Vec::<u8>::try_from(input).unwrap())
                        .unwrap();
                    self.session = Some((session.clone(), cipher));
                    Value::from(public.to_vec())
                };
                reply(request, (output, session))
            }
            "Close" => {
                if let Some((session, _)) = self.session.take() {
                    assert_eq!(target, session.as_str());
                }
                reply(request, ())
            }
            "SearchItems" => {
                assert_eq!((interface, target), (COLLECTION, VAULT));
                if state.fault == Fault::Denied {
                    return vec![
                        Message::error(&header, "org.freedesktop.DBus.Error.AccessDenied")
                            .unwrap()
                            .sender(OWNER)
                            .unwrap()
                            .build(&"sensitive provider diagnostic")
                            .unwrap(),
                    ];
                }
                let attrs: Attributes = body.deserialize().unwrap();
                let mut found: Vec<_> = state
                    .items
                    .iter()
                    .filter(|e| attrs.iter().all(|(k, v)| e.attributes.get(k) == Some(v)))
                    .map(|e| e.path.clone())
                    .collect();
                if !found.is_empty() && state.fault == Fault::Duplicate {
                    found.push(found[0].clone());
                }
                reply(request, found)
            }
            "CreateItem" => {
                assert_eq!(target, VAULT);
                let (mut props, secret, replace): (HashMap<String, OwnedValue>, Secret, bool) =
                    body.deserialize().unwrap();
                assert!(!replace);
                let label = props.remove("org.freedesktop.Secret.Item.Label").unwrap();
                assert_eq!(String::try_from(label).unwrap(), "Collective");
                let attrs = props
                    .remove("org.freedesktop.Secret.Item.Attributes")
                    .unwrap();
                let attributes = Attributes::try_from(attrs).unwrap();
                assert!(props.is_empty() && attributes["application"] == "Collective");
                let len = if let Some(id) = attributes.get("item") {
                    assert_eq!(attributes.len(), 2);
                    assert!(id.len() == 64 && id.bytes().all(|b| b.is_ascii_hexdigit()));
                    33
                } else {
                    assert_eq!(attributes.len(), 3);
                    for name in ["store", "generation"] {
                        assert!(
                            attributes[name].len() == 32
                                && attributes[name].bytes().all(|b| b.is_ascii_hexdigit())
                        );
                    }
                    32
                };
                let (session, cipher) = self.session.as_ref().unwrap();
                assert!(secret.0 == *session && secret.3 == "application/octet-stream");
                let mut key = Zeroizing::new(vec![0; len]);
                cipher.decrypt(&secret.1, &secret.2, &mut key).unwrap();
                no_plain_key(request, &key);
                let item = path(&format!("{VAULT}/i{}", state.sessions));
                self.pending = Some(Change::Add(Entry {
                    path: item,
                    attributes,
                    key,
                }));
                reply(request, (path("/"), path(PROMPT)))
            }
            "GetSecret" => {
                let (session, cipher) = self.session.as_ref().unwrap();
                assert_eq!(&body.deserialize::<OwnedObjectPath>().unwrap(), session);
                if let Some(previous) = state.confirmed_at.take() {
                    assert!(self.number > previous);
                }
                let entry = state
                    .items
                    .iter()
                    .find(|e| e.path.as_str() == target)
                    .unwrap();
                let (iv, encrypted) = cipher.encrypt(&entry.key).unwrap();
                let bound = if state.fault == Fault::WrongSession {
                    path("/")
                } else {
                    session.clone()
                };
                let response = reply(
                    request,
                    ((bound, iv, encrypted, "application/octet-stream"),),
                );
                no_plain_key(&response, &entry.key);
                state.reads += 1;
                if state.fault == Fault::AllowOnce {
                    // KeePassXC consumes a one-shot grant on GetSecret.
                    state.fault = Fault::ItemLocked;
                }
                response
            }
            "Delete" => {
                self.pending = Some(Change::Remove(path(target)));
                reply(request, path(PROMPT))
            }
            "Unlock" => {
                self.pending = Some(Change::Authorize(body.deserialize().unwrap()));
                reply(request, (Vec::<OwnedObjectPath>::new(), path(PROMPT)))
            }
            "Prompt" => {
                assert_eq!(target, PROMPT);
                state.prompts += 1;
                let dismissed = state.fault == Fault::CancelPrompt;
                let result = match self.pending.take().unwrap() {
                    _ if dismissed => Value::from(""),
                    Change::Add(entry) => {
                        let item = entry.path.clone();
                        state.items.push(entry);
                        Value::from(item)
                    }
                    Change::Remove(item) => {
                        if state.fault != Fault::IgnoreDelete {
                            state.items.retain(|e| e.path != item);
                        }
                        Value::from("")
                    }
                    Change::Authorize(items) => {
                        state.fault = Fault::None;
                        Value::from(items)
                    }
                };
                let completed =
                    Message::signal(PROMPT, "org.freedesktop.Secret.Prompt", "Completed")
                        .unwrap()
                        .sender(OWNER)
                        .unwrap()
                        .build(&(dismissed, result))
                        .unwrap();
                return vec![reply(request, ()), completed];
            }
            _ => panic!("unexpected Secret Service method"),
        };
        vec![response]
    }
}

#[test]
fn enrollment_has_no_fallback_or_alias() {
    for address in [
        "tcp:host=localhost",
        "unix:abstract=bus",
        "autolaunch:",
        "unix:path=relative",
        "unix:path=/a;unix:path=/b",
        "unix:path=/a,guid=x",
        "unix:path=/a/../b",
        "unix:path=/a%3bb",
    ] {
        let mut config = enrollment();
        config.bus_address = address.into();
        assert_eq!(config.socket(), Err(Unsupported));
    }
    for name in [
        "aliases/default",
        "aliases/session",
        "collection/session",
        "collection/local/item",
    ] {
        let mut config = enrollment();
        config.collection_path = format!("{ROOT}/{name}");
        assert_eq!(config.validate(), Err(Unsupported));
    }
    for exe in [
        "/usr/bin/other",
        "/app/bin/keepassxc",
        "/tmp/.mount_kp/usr/bin/keepassxc",
    ] {
        let mut config = enrollment();
        config.executable = exe.into();
        assert_eq!(config.validate(), Err(Unsupported));
    }
}

#[test]
fn verifies_owner_and_unlocked_persistent_collection_before_exchanging_keys() {
    for (fault, expected) in [
        (Fault::WrongUser, Denied),
        (Fault::WrongExecutable, Unsupported),
        (Fault::DeletedExecutable, Unsupported),
        (Fault::WrongLabel, Unsupported),
        (Fault::OtherCollection, Unsupported),
        (Fault::Session, Unsupported),
        (Fault::Locked, Locked),
        (Fault::Plain, Unsupported),
    ] {
        let bus = Double::default();
        bus.fault(fault);
        assert_eq!(bus.provider(false).err(), Some(LinuxCustodyError(expected)));
        assert_eq!(
            bus.0.lock().unwrap().sessions,
            usize::from(fault == Fault::Plain)
        );
    }
}

#[test]
fn the_disk_store_reopens_unattended_and_stops_on_lease_loss() {
    use crate::objects::{ObjectStore, tests};

    tests::with_account(|account, _| {
        let bus = Double::default();
        let interactive = bus.provider(true).unwrap();
        let mut store =
            ObjectStore::create_confirmed(account, &interactive, tests::LIMITS).unwrap();
        let (cid, bytes) = tests::object(b"synthetic vault test");
        store.put_object(&cid, bytes.clone()).unwrap();
        store.flush().unwrap();
        drop(store);
        let unattended = bus.provider(false).unwrap();
        let mut reopened = ObjectStore::open(account, &unattended).unwrap();
        assert_eq!(reopened.get_object(&cid).unwrap(), bytes);
        bus.fault(Fault::Relocked);
        assert_eq!(reopened.get_object(&cid), Err(Locked.into()));
        bus.fault(Fault::None);
        assert_eq!(reopened.put_object(&cid, bytes), Err(Locked.into()));
        assert_eq!(bus.0.lock().unwrap().changes, [VaultChange::Created]);
    });
}

#[test]
fn rotation_cancellation_leaves_a_tracked_spare_until_interactive_cleanup() {
    use crate::objects::{FsLocalStore, ObjectStore, PendingRotation, Rotation, tests};

    tests::with_account(|account, _| {
        let bus = Double::default();
        let interactive = bus.provider(true).unwrap();
        let store = FsLocalStore::new(
            ObjectStore::create_confirmed(account, &interactive, tests::LIMITS).unwrap(),
        );
        let original = store.checkpoint().unwrap();
        bus.fault(Fault::CancelSave);
        assert_eq!(store.rotate(&interactive), Err(Cancelled.into()));
        bus.fault(Fault::None);
        let unattended = bus.provider(false).unwrap();
        let store = FsLocalStore::new(ObjectStore::open(account, &unattended).unwrap());
        assert_eq!(store.checkpoint().unwrap(), original);
        let pending = PendingRotation::OriginalSelected;
        assert_eq!(store.pending_rotation().unwrap(), Some(pending));
        assert_eq!(store.rotate(&unattended), Err(Denied.into()));
        assert_eq!(bus.0.lock().unwrap().items.len(), 2);
        assert_eq!(
            store.rotate(&interactive).unwrap(),
            Rotation::Cleaned(pending)
        );
        assert_eq!(store.checkpoint().unwrap(), original);
        assert_eq!(store.rotate(&interactive).unwrap(), Rotation::Rotated);
        assert_ne!(store.checkpoint().unwrap(), original);
        store.retire(&interactive).unwrap();
        use VaultChange::*;
        let state = bus.0.lock().unwrap();
        assert!(state.items.is_empty());
        assert_eq!(
            state.changes,
            [Created, Created, Deleted, Created, Deleted, Deleted]
        );
    });
}

#[test]
fn confirms_new_keys_reopens_offline_and_retires_only_the_obsolete_item() {
    let bus = Double::default();
    let provider = bus.provider(true).unwrap();
    let first = provider.provision(None).unwrap();
    let identity = first.identity();
    let id = CheckpointId {
        identity,
        revision: 1,
    };
    let rows = SealedInventory::new();
    let proof = first.seal_checkpoint(id, &rows).unwrap();
    drop(first);
    assert_eq!(
        provider.provision(None).err(),
        Some(IncompleteCreation.into())
    );
    let unattended = bus.provider(false).unwrap();
    unattended
        .unlock(identity)
        .unwrap()
        .verify_checkpoint(id, &rows, &proof)
        .unwrap();
    let second = provider.provision(Some(identity)).unwrap();
    assert_eq!(identity.store, second.identity().store);
    assert_ne!(identity.generation, second.identity().generation);
    bus.fault(Fault::IgnoreDelete);
    assert_eq!(
        provider.retire(identity),
        Err(LocalStoreError::OutcomeUnknown)
    );
    bus.fault(Fault::CancelSave);
    assert_eq!(provider.retire(identity), Err(Cancelled.into()));
    assert_eq!(provider.retire(identity), Err(Cancelled.into()));
    bus.fault(Fault::None);
    provider.retire(identity).unwrap();
    assert_eq!(provider.unlock(identity).err(), Some(MissingKey.into()));
    second.recheck().unwrap();
    let state = bus.0.lock().unwrap();
    assert_eq!(state.items.len(), 1);
    use VaultChange::*;
    assert_eq!(
        state.changes,
        [Created, Created, Deleted, Deleted, Deleted, Deleted]
    );
}

#[test]
fn restore_provisions_an_independent_persisted_item_without_allowing_second_setup() {
    let bus = Double::default();
    let provider = bus.provider(true).unwrap();
    let old = provider.provision(None).unwrap().identity();
    assert_eq!(
        bus.provider(false).unwrap().provision_restore().err(),
        Some(Denied.into())
    );
    let new = provider.provision_restore().unwrap().identity();
    assert_ne!(new.store, old.store);
    assert_ne!(new.generation, old.generation);
    provider.unlock(old).unwrap().recheck().unwrap();
    provider.unlock(new).unwrap().recheck().unwrap();
    assert_eq!(
        provider.provision(None).err(),
        Some(IncompleteCreation.into())
    );
    assert_eq!(bus.0.lock().unwrap().changes, [VaultChange::Created; 2]);
}

#[test]
fn scoped_items_survive_storage_retirement_and_mixed_selectors_fail_closed() {
    use crate::signing::Role;

    let bus = Double::default();
    let provider = bus.provider(true).unwrap();
    let governor = DailyKey::generate(Role::Governance).unwrap();
    let (id, public) = (governor.lookup(), governor.public());
    provider.insert(governor).unwrap();
    let storage = provider.provision(None).unwrap().identity();
    let unattended = bus.provider(false).unwrap();
    assert_eq!(
        unattended.insert(DailyKey::generate(Role::Publisher).unwrap()),
        Err(Denied.into())
    );
    assert_eq!(
        unattended.with_key(&id, |key| key.check(Role::Publisher, &public)),
        Err(Denied.into())
    );
    {
        let mut state = bus.0.lock().unwrap();
        let name = state.items[0].attributes["item"].clone();
        state.items[1].attributes.insert("item".into(), name);
    }
    assert_eq!(provider.retire(storage), Err(CannotVerifyStore.into()));
    assert_eq!(
        provider.verify_uninitialized(),
        Err(IncompleteCreation.into())
    );
    assert_eq!(
        unattended.with_key(&id, |_| Ok(())),
        Err(CannotVerifyStore.into())
    );
    bus.0.lock().unwrap().items[1].attributes.remove("item");
    provider.retire(storage).unwrap();
    provider.verify_uninitialized().unwrap();
    unattended
        .with_key(&id, |key| key.check(Role::Governance, &public))
        .unwrap();
    bus.0.lock().unwrap().items[0].attributes.remove("item");
    assert_eq!(
        provider.verify_uninitialized(),
        Err(IncompleteCreation.into())
    );
    assert_eq!(bus.0.lock().unwrap().items.len(), 1);
}

#[test]
fn signer_creation_checks_persistence_and_reauthorizes_the_same_store() {
    use crate::objects::{ObjectStore, tests};
    use crate::signing::Role;

    tests::with_account(|account, _| {
        let bus = Double::default();
        let provider = bus.provider(true).unwrap();
        let mut store = ObjectStore::create_confirmed(account, &provider, tests::LIMITS).unwrap();
        let key = DailyKey::generate(Role::Publisher).unwrap();
        let (id, public) = (key.lookup(), key.public());
        store.insert_signer(&provider, key).unwrap();
        store.storage_usage().unwrap();
        provider
            .with_key(&id, |key| key.check(Role::Publisher, &public))
            .unwrap();
        bus.fault(Fault::Substitute);
        assert_eq!(
            store.insert_signer(&provider, DailyKey::generate(Role::Governance).unwrap()),
            Err(CannotVerifyStore.into())
        );
        assert_eq!(store.storage_usage(), Err(Locked.into()));
        assert_eq!(bus.0.lock().unwrap().items.len(), 3);
    });
}

#[test]
fn cancellation_or_failed_readback_preserves_one_sided_state() {
    for (fault, expected) in [
        (Fault::CancelSave, Cancelled),
        (Fault::Substitute, CannotVerifyStore),
    ] {
        let bus = Double::default();
        let provider = bus.provider(true).unwrap();
        bus.fault(fault);
        assert_eq!(provider.provision(None).err(), Some(expected.into()));
        bus.fault(Fault::None);
        assert_eq!(
            provider.verify_uninitialized(),
            Err(IncompleteCreation.into())
        );
        assert_eq!(
            provider.provision(None).err(),
            Some(IncompleteCreation.into())
        );
        assert_eq!(bus.0.lock().unwrap().items.len(), 1);
    }
}

#[test]
fn denied_cancelled_and_headless_requests_never_leak_or_prompt_for_access() {
    let bus = Double::default();
    let interactive = bus.provider(true).unwrap();
    bus.fault(Fault::CancelPrompt);
    assert_eq!(interactive.provision(None).err(), Some(Cancelled.into()));
    bus.fault(Fault::None);
    let identity = interactive.provision(None).unwrap().identity();
    let provider = bus.provider(false).unwrap();
    let prompts = bus.0.lock().unwrap().prompts;
    for (fault, expected) in [
        (Fault::ItemLocked, Locked),
        (Fault::Denied, Denied),
        (Fault::Duplicate, CannotVerifyStore),
        (Fault::WrongSession, Unsupported),
    ] {
        bus.fault(fault);
        let error = provider.unlock(identity).err().unwrap();
        assert_eq!(error, LocalStoreError::Protection(expected));
        let guidance = LinuxCustodyError(expected);
        assert!(
            guidance
                .to_string()
                .contains("KeePassXC FreeDesktop Secret Service")
        );
        assert!(
            !format!("{error:?} {error} {guidance:?} {guidance}")
                .contains("sensitive provider diagnostic")
        );
    }
    assert_eq!(provider.provision(None).err(), Some(Denied.into()));
    assert_eq!(provider.retire(identity), Err(Denied.into()));
    assert_eq!(bus.0.lock().unwrap().prompts, prompts);
    bus.fault(Fault::ItemLocked);
    interactive.unlock(identity).unwrap().recheck().unwrap();
}

#[test]
fn loss_during_a_checkpoint_or_an_intervening_lock_permanently_closes_the_lease() {
    let bus = Double::default();
    let provider = bus.provider(true).unwrap();
    let lease = provider.provision(None).unwrap();
    let identity = lease.identity();
    let id = CheckpointId {
        identity,
        revision: 1,
    };
    let rows = SealedInventory::from([(
        LookupToken([0; 32]),
        Arc::from(vec![0; 2 * 1024 * 1024 + 1]),
    )]);
    {
        let mut state = bus.0.lock().unwrap();
        state.lose_service_at = state.checks + 3;
    }
    assert_eq!(lease.seal_checkpoint(id, &rows), Err(Unavailable.into()));
    bus.fault(Fault::None);
    assert_eq!(lease.recheck(), Err(Locked.into()));
    for (fault, expected) in [
        (Fault::Relocked, Locked),
        (Fault::ItemChanged, Locked),
        (Fault::Locked, Locked),
        (Fault::ItemLocked, Locked),
        (Fault::Denied, Denied),
        (Fault::WrongExecutable, Unsupported),
    ] {
        let lease = provider.unlock(identity).unwrap();
        bus.fault(fault);
        assert_eq!(lease.recheck(), Err(expected.into()));
        bus.fault(Fault::None);
        assert_eq!(lease.recheck(), Err(Locked.into()));
    }
}

#[test]
fn non_dumpable_owner_works_and_rechecks_do_not_repeat_dh_reads() {
    let bus = Double::default();
    bus.fault(Fault::NonDumpableNative);
    let provider = bus.provider(true).unwrap();
    let lease = provider.provision(None).unwrap();
    let identity = lease.identity();
    let (reads_after_provision, sessions_after_provision) = {
        let state = bus.0.lock().unwrap();
        (state.reads, state.sessions)
    };
    assert_eq!(reads_after_provision, 1);

    let checkpoint = CheckpointId {
        identity,
        revision: 1,
    };
    let record = StoreRecord {
        key: RecordKey::Metadata(MetadataNamespace::new("note"), b"hello".as_slice().into()),
        value: b"world".as_slice().into(),
    };
    let token = lease.lookup_token(&record.key).unwrap();
    let context = RecordContext {
        checkpoint,
        purpose: RecordPurpose::Metadata,
        token,
    };
    let sealed = lease.seal(context, &record).unwrap();
    let opened = lease.open(context, &sealed).unwrap();
    assert!(opened.key == record.key);
    assert!(opened.value == record.value);
    let rows = SealedInventory::from([(token, sealed)]);
    let proof = lease.seal_checkpoint(checkpoint, &rows).unwrap();
    lease.verify_checkpoint(checkpoint, &rows, &proof).unwrap();
    lease.recheck().unwrap();
    {
        let state = bus.0.lock().unwrap();
        assert_eq!(state.reads, reads_after_provision);
        assert_eq!(state.sessions, sessions_after_provision);
    }

    // Unlock reads the secret exactly once and uses lightweight checks thereafter.
    let reopened = provider.unlock(identity).unwrap();
    let (reads_after_unlock, sessions_after_unlock) = {
        let state = bus.0.lock().unwrap();
        (state.reads, state.sessions)
    };
    assert_eq!(reads_after_unlock, reads_after_provision + 1);
    assert_eq!(sessions_after_unlock, sessions_after_provision + 1);
    reopened
        .verify_checkpoint(checkpoint, &rows, &proof)
        .unwrap();
    reopened.recheck().unwrap();
    {
        let state = bus.0.lock().unwrap();
        assert_eq!(state.reads, reads_after_unlock);
        assert_eq!(state.sessions, sessions_after_unlock);
    }

    // A one-shot "Allow Once" grant is consumed on GetSecret and fails immediately.
    bus.fault(Fault::AllowOnce);
    assert_eq!(provider.unlock(identity).err(), Some(Locked.into()));
}
