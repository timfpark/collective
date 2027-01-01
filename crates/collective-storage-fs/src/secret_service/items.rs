//! Only collection-local lookup. Global search can implicitly ask the
//! user to unlock unrelated vaults and never establishes absence here.

use std::collections::HashMap;
use std::sync::Arc;

use collective_storage::ProtectionError::{
    CannotVerifyStore, Denied, IncompleteCreation, Locked, MissingKey, Unsupported,
};
use collective_storage::{StoreIdentity, StoreProtection};
use zbus::zvariant::{OwnedObjectPath, OwnedValue, Value};
use zeroize::Zeroizing;

use super::bus::{COLLECTION, Changes, Client, ROOT, SERVICE};
use super::transfer::{ALGORITHM, Cipher, Exchange};
use super::{Access, child};
use crate::signing::{DailyKey, Lookup, opaque_name};
use crate::{Result, SodiumProtection};

const ITEM: &str = "org.freedesktop.Secret.Item";
const LABEL: &str = "Collective";
const BINARY: &str = "application/octet-stream";

type Secret = (OwnedObjectPath, Vec<u8>, Vec<u8>, String);
type Attributes = HashMap<String, String>;

#[derive(Clone, Copy)]
pub(super) enum Item {
    Storage(StoreIdentity),
    Daily(Lookup),
}

fn attributes(identity: Option<Item>) -> Attributes {
    let mut attributes = Attributes::from([("application".into(), LABEL.into())]);
    match identity {
        Some(Item::Storage(id)) => {
            for (name, bytes) in [("store", id.store), ("generation", id.generation)] {
                attributes.insert(name.into(), format!("{:032x}", u128::from_be_bytes(bytes)));
            }
        }
        Some(Item::Daily(id)) => {
            attributes.insert("item".into(), opaque_name(&id));
        }
        None => {}
    }
    attributes
}

fn daily_name(actual: &Attributes) -> Option<&str> {
    let name = actual.get("item")?;
    (name.len() == 64
        && name.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        && !["generation", "store", "purpose"]
            .iter()
            .any(|k| actual.contains_key(*k)))
    .then_some(name)
}

impl Client {
    pub(super) fn with_session<T>(
        &self,
        action: impl FnOnce(&OwnedObjectPath, Cipher) -> Access<T>,
    ) -> Access<T> {
        let exchange = Exchange::new()?;
        let input = Value::from(exchange.public().to_vec());
        let (output, path): (OwnedValue, OwnedObjectPath) =
            self.call(ROOT, SERVICE, "OpenSession", &(ALGORITHM, input))?;
        child("/org/freedesktop/secrets/session", path.as_str())?;
        let result = Vec::<u8>::try_from(output)
            .map_err(|_| Unsupported)
            .and_then(|peer| exchange.finish(&peer))
            .and_then(|cipher| {
                self.verify()?;
                action(&path, cipher)
            });
        let closed = self.call::<()>(
            path.as_str(),
            "org.freedesktop.Secret.Session",
            "Close",
            &(),
        );
        let value = result?;
        closed?;
        Ok(value)
    }

    fn search(&self, identity: Option<Item>) -> Access<Vec<OwnedObjectPath>> {
        self.verify()?;
        let paths = self.call(
            self.collection(),
            COLLECTION,
            "SearchItems",
            &attributes(identity),
        )?;
        // A locked KeePassXC collection can return an empty search.
        self.verify()?;
        Ok(paths)
    }

    fn checked_attributes(&self, item: &OwnedObjectPath) -> Access<Attributes> {
        child(self.collection(), item.as_str())?;
        let actual: Attributes = self.property(item.as_str(), ITEM, "Attributes")?;
        if actual.get("application").map(String::as_str) != Some(LABEL)
            || self.property::<String>(item.as_str(), ITEM, "Label")? != LABEL
        {
            return Err(CannotVerifyStore);
        }
        Ok(actual)
    }

    pub(super) fn verify_absent(&self, id: Option<Item>) -> Access<()> {
        let changes = self.watch()?;
        let paths = self.search(id)?;
        // The application-wide storage probe must still see legacy items,
        // partial selectors and orphans. Ignore only unambiguous daily items.
        let mut seen = std::collections::BTreeSet::new();
        for item in paths {
            if id.is_some() {
                return Err(IncompleteCreation);
            }
            let actual = self.checked_attributes(&item)?;
            let name = daily_name(&actual).ok_or(IncompleteCreation)?;
            if !seen.insert(name.to_owned()) {
                return Err(CannotVerifyStore);
            }
        }
        self.verify()?;
        changes.check()
    }

    fn find(&self, id: Item) -> Access<Option<OwnedObjectPath>> {
        let mut paths = self.search(Some(id))?;
        if paths.len() > 1 {
            return Err(CannotVerifyStore);
        }
        let Some(item) = paths.pop() else {
            return Ok(None);
        };
        let actual = self.checked_attributes(&item)?;
        // KeePassXC adds its own read-only attributes.
        let scoped = match id {
            Item::Storage(_) => !actual.contains_key("item") && !actual.contains_key("purpose"),
            Item::Daily(_) => daily_name(&actual).is_some(),
        };
        if !scoped
            || !attributes(Some(id))
                .iter()
                .all(|(k, v)| actual.get(k) == Some(v))
        {
            return Err(CannotVerifyStore);
        }
        Ok(Some(item))
    }

    pub(super) fn create(&self, id: Item, key: &[u8]) -> Access<()> {
        self.verify_absent(Some(id))?;
        let properties = HashMap::from([
            ("org.freedesktop.Secret.Item.Label", Value::from(LABEL)),
            (
                "org.freedesktop.Secret.Item.Attributes",
                Value::from(attributes(Some(id))),
            ),
        ]);
        let created = self.with_session(|session, cipher| {
            let (iv, encrypted) = cipher.encrypt(key)?;
            drop(cipher);
            let secret = (session, iv, encrypted, BINARY);
            let (item, prompt): (OwnedObjectPath, OwnedObjectPath) = self.call(
                self.collection(),
                COLLECTION,
                "CreateItem",
                &(properties, secret, false),
            )?;
            match (item.as_str(), prompt.as_str()) {
                ("/", "/") => Err(IncompleteCreation),
                (_, "/") => Ok(item),
                ("/", _) => self.prompt(&prompt)?.try_into().map_err(|_| Unsupported),
                _ => Err(Unsupported),
            }
        })?;
        child(self.collection(), created.as_str())?;
        if self.find(id)?.as_ref() != Some(&created) {
            return Err(IncompleteCreation);
        }
        Ok(())
    }

    fn authorize(&self, item: &OwnedObjectPath, interactive: bool) -> Access<()> {
        if !self.property::<bool>(item.as_str(), ITEM, "Locked")? {
            return Ok(());
        }
        if !interactive {
            return Err(Locked);
        }
        self.verify()?;
        let (mut unlocked, prompt): (Vec<OwnedObjectPath>, OwnedObjectPath) =
            self.call(ROOT, SERVICE, "Unlock", &std::slice::from_ref(item))?;
        if prompt.as_str() != "/" {
            unlocked = self.prompt(&prompt)?.try_into().map_err(|_| Unsupported)?;
        }
        if unlocked != std::slice::from_ref(item)
            || self.property::<bool>(item.as_str(), ITEM, "Locked")?
        {
            return Err(Denied);
        }
        Ok(())
    }
}

/// One authorized item on one connection. Never prompt during a recheck
/// or retain a transfer key between reads, even on a live lease.
pub(super) struct Lease {
    client: Client,
    changes: Changes,
    item: OwnedObjectPath,
}

impl Lease {
    pub(super) fn open(client: Client, id: Item, interactive: bool) -> Access<Self> {
        let changes = client.watch()?;
        let item = client.find(id)?;
        changes.check()?;
        let item = item.ok_or(MissingKey)?;
        client.authorize(&item, interactive)?;
        changes.check()?;
        Ok(Self {
            client,
            changes,
            item,
        })
    }

    fn check(&self) -> Access<()> {
        self.changes.check()?;
        self.client.verify()?;
        self.client.authorize(&self.item, false)?;
        self.changes.check()
    }

    fn watch_item(&self) -> Access<()> {
        self.changes.watch_item(&self.client, &self.item)?;
        self.check()
    }

    fn read(&self, key: &mut [u8]) -> Access<()> {
        self.client.with_session(|session, cipher| {
            let (path, iv, data, content): Secret =
                self.client
                    .call(self.item.as_str(), ITEM, "GetSecret", session)?;
            let data = Zeroizing::new(data);
            if path != *session || content != BINARY || iv.is_empty() {
                return Err(Unsupported);
            }
            cipher.decrypt(&iv, &data, key)
        })
    }

    pub(super) fn into_protection(self, id: StoreIdentity) -> Result<Box<dyn StoreProtection>> {
        let lease = Arc::new(self);
        let reader = Arc::clone(&lease);
        let checker = Arc::clone(&lease);
        let protection = SodiumProtection::unlock(
            id,
            move |_, key| reader.read(key.as_bytes_mut()),
            move || checker.check(),
        )?;
        lease.watch_item()?;
        Ok(Box::new(protection))
    }

    pub(super) fn verify_and_bind(
        self,
        protection: SodiumProtection,
    ) -> Result<Box<dyn StoreProtection>> {
        let lease = Arc::new(self);
        let reader = Arc::clone(&lease);
        let checker = Arc::clone(&lease);
        let checked = protection.verify_reopen_and_bind(
            move |_, key| reader.read(key.as_bytes_mut()),
            move || checker.check(),
        )?;
        lease.watch_item()?;
        Ok(Box::new(checked))
    }

    pub(super) fn signer(&self, id: Lookup) -> Result<DailyKey> {
        self.watch_item()?;
        let key = DailyKey::load(id, |bytes| Ok(self.read(bytes)?))?;
        self.recheck(Item::Daily(id))?;
        Ok(key)
    }

    pub(super) fn recheck(&self, id: Item) -> Access<()> {
        if self.client.find(id)?.as_ref() != Some(&self.item) {
            return Err(CannotVerifyStore);
        }
        self.check()
    }

    pub(super) fn delete(self, id: StoreIdentity) -> Result<()> {
        let lease = Arc::new(self);
        lease.watch_item()?;
        let reader = Arc::clone(&lease);
        let checker = Arc::clone(&lease);
        drop(SodiumProtection::unlock(
            id,
            move |_, key| reader.read(key.as_bytes_mut()),
            move || checker.check(),
        )?);
        lease.recheck(Item::Storage(id))?;
        let prompt: OwnedObjectPath =
            lease
                .client
                .call(lease.item.as_str(), ITEM, "Delete", &())?;
        if prompt.as_str() != "/" {
            lease.client.prompt(&prompt)?;
        }
        Ok(())
    }
}
