//! Pin both the bus and the unique owner. Never send a secret or invoke a
//! method via the activatable service name. Read properties without a cache.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_io::{Timer, block_on};
use collective_storage::ProtectionError::{
    self, Cancelled, Denied, Locked, Unavailable, Unsupported,
};
use futures_lite::{StreamExt, future};
use rustix::process::geteuid;
use serde::{Serialize, de::DeserializeOwned};
use zbus::names::OwnedUniqueName;
use zbus::zvariant::{OwnedObjectPath, OwnedValue, Type};
use zbus::{Connection, MatchRule, MessageStream, message};

use super::login::Login;
use super::{Access, LinuxEnrollment, child};

const DBUS: &str = "org.freedesktop.DBus";
const BUS_PATH: &str = "/org/freedesktop/DBus";
const NAME: &str = "org.freedesktop.secrets";
pub(super) const ROOT: &str = "/org/freedesktop/secrets";
pub(super) const SERVICE: &str = "org.freedesktop.Secret.Service";
pub(super) const COLLECTION: &str = "org.freedesktop.Secret.Collection";
const PROMPT: &str = "org.freedesktop.Secret.Prompt";

fn failure(error: zbus::Error) -> ProtectionError {
    // Neither a failed search nor an unknown object proves item absence.
    let zbus::Error::MethodError(name, ..) = error else {
        return Unavailable;
    };
    match name.as_str() {
        "org.freedesktop.Secret.Error.IsLocked" => Locked,
        "org.freedesktop.DBus.Error.AccessDenied" | "org.freedesktop.DBus.Error.AuthFailed" => {
            Denied
        }
        "org.freedesktop.DBus.Error.Cancelled" | "org.freedesktop.Secret.Error.Cancelled" => {
            Cancelled
        }
        "org.freedesktop.DBus.Error.NotSupported"
        | "org.freedesktop.DBus.Error.InvalidArgs"
        | "org.freedesktop.DBus.Error.UnknownInterface"
        | "org.freedesktop.DBus.Error.UnknownMethod" => Unsupported,
        _ => Unavailable,
    }
}

fn bounded<T>(seconds: u64, work: impl Future<Output = Access<T>>) -> Access<T> {
    block_on(future::or(work, async {
        Timer::after(Duration::from_secs(seconds)).await;
        Err(Unavailable)
    }))
}

pub(super) fn wait<T>(work: impl Future<Output = zbus::Result<T>>) -> Access<T> {
    bounded(10, async { work.await.map_err(failure) })
}

fn call<T: DeserializeOwned + Type>(
    connection: &Connection,
    destination: &str,
    path: &str,
    interface: &str,
    method: &str,
    args: &(impl Serialize + Type),
) -> Access<T> {
    let reply =
        wait(connection.call_method(Some(destination), path, Some(interface), method, args))?;
    if reply.header().sender().map(|s| s.as_str()) != Some(destination) {
        return Err(Unsupported);
    }
    reply.body().deserialize().map_err(|_| Unsupported)
}

fn owner(connection: &Connection) -> Access<OwnedUniqueName> {
    let name: OwnedUniqueName = call(connection, DBUS, BUS_PATH, DBUS, "GetNameOwner", &NAME)?;
    if !name.starts_with(':') {
        return Err(Unsupported);
    }
    Ok(name)
}

#[derive(Clone)]
pub(super) struct Client {
    connection: Connection,
    login: Arc<dyn Login>,
    enrollment: Arc<LinuxEnrollment>,
    owner: OwnedUniqueName,
    uid: u32,
}

impl Client {
    pub(super) fn connect(enrollment: LinuxEnrollment, login: Arc<dyn Login>) -> Access<Self> {
        enrollment.validate()?;
        let connection = login.connect(enrollment.socket()?)?;
        let client = Self {
            owner: owner(&connection)?,
            uid: geteuid().as_raw(),
            connection,
            enrollment: Arc::new(enrollment),
            login,
        };
        client.verify()?;
        Ok(client)
    }

    pub(super) fn fresh(&self) -> Access<Self> {
        let connection = self.login.connect(self.enrollment.socket()?)?;
        if connection.server_guid() != self.connection.server_guid() {
            return Err(Unavailable);
        }
        let client = Self {
            connection,
            ..self.clone()
        };
        client.verify()?;
        Ok(client)
    }

    fn verify_owner(&self) -> Access<()> {
        if owner(&self.connection)? != self.owner {
            return Err(Unavailable);
        }
        let credential = |method| -> Access<u32> {
            call(
                &self.connection,
                DBUS,
                BUS_PATH,
                DBUS,
                method,
                &self.owner.as_str(),
            )
        };
        if self.uid != geteuid().as_raw() || credential("GetConnectionUnixUser")? != self.uid {
            return Err(Denied);
        }
        let pid = credential("GetConnectionUnixProcessID")?;
        if pid == 0 {
            return Err(Unsupported);
        }
        let process = self.login.process(pid, &self.enrollment)?;
        self.enrollment.verify_process(pid, self.uid, &process)
    }

    pub(super) fn collection(&self) -> &str {
        &self.enrollment.collection_path
    }

    pub(super) fn bind_receipt(&self, digest: &mut sha2::Sha256) {
        use sha2::Digest;

        for field in [
            self.enrollment.bus_address.as_bytes(),
            self.enrollment.executable.as_os_str().as_encoded_bytes(),
            self.enrollment.collection_path.as_bytes(),
            self.enrollment.collection_label.as_bytes(),
        ] {
            digest.update((field.len() as u64).to_be_bytes());
            digest.update(field);
        }
    }

    pub(super) fn call<T: DeserializeOwned + Type>(
        &self,
        path: &str,
        interface: &str,
        method: &str,
        args: &(impl Serialize + Type),
    ) -> Access<T> {
        call(&self.connection, &self.owner, path, interface, method, args)
    }

    pub(super) fn property<T: TryFrom<OwnedValue>>(
        &self,
        path: &str,
        interface: &str,
        name: &str,
    ) -> Access<T> {
        let value: OwnedValue = self.call(
            path,
            "org.freedesktop.DBus.Properties",
            "Get",
            &(interface, name),
        )?;
        T::try_from(value).map_err(|_| Unsupported)
    }

    pub(super) fn verify(&self) -> Access<()> {
        self.verify_owner()?;
        let collection = self.collection();
        let paths: Vec<OwnedObjectPath> = self.property(ROOT, SERVICE, "Collections")?;
        let session: OwnedObjectPath = self.call(ROOT, SERVICE, "ReadAlias", &"session")?;
        if session.as_str() == collection || !paths.iter().any(|p| p.as_str() == collection) {
            return Err(Unsupported);
        }
        if self.property::<bool>(collection, COLLECTION, "Locked")? {
            return Err(Locked);
        }
        if self.property::<String>(collection, COLLECTION, "Label")?
            != self.enrollment.collection_label
        {
            return Err(Unsupported);
        }
        Ok(())
    }

    pub(super) fn access(&self) -> impl Fn() -> Access<()> + Send + Sync + 'static {
        let client = self.clone();
        move || client.verify_owner()
    }

    fn signals(&self, rule: MatchRule<'_>) -> Access<MessageStream> {
        wait(MessageStream::for_match_rule(rule, &self.connection, None))
    }

    pub(super) fn prompt(&self, path: &OwnedObjectPath) -> Access<OwnedValue> {
        child("/org/freedesktop/secrets/prompt", path.as_str())?;
        let rule = MatchRule::builder()
            .msg_type(message::Type::Signal)
            .sender(self.owner.as_str())
            .map_err(failure)?
            .path(path.as_str())
            .map_err(failure)?
            .interface(PROMPT)
            .map_err(failure)?
            .member("Completed")
            .map_err(failure)?
            .build();
        let mut completed = self.signals(rule)?;
        self.verify()?;
        self.call::<()>(path.as_str(), PROMPT, "Prompt", &"")?;
        let message = bounded(120, async {
            completed.next().await.ok_or(Unavailable)?.map_err(failure)
        })?;
        let (dismissed, result): (bool, OwnedValue) =
            message.body().deserialize().map_err(|_| Unsupported)?;
        if dismissed {
            return Err(Cancelled);
        }
        self.verify()?;
        Ok(result)
    }

    pub(super) fn watch(&self) -> Access<Changes> {
        // KeePassXC emits CollectionChanged on lock and unlock. A transition
        // between two reads must invalidate the original lease as well.
        let collection = MatchRule::builder()
            .msg_type(message::Type::Signal)
            .sender(self.owner.as_str())
            .map_err(failure)?
            .path(ROOT)
            .map_err(failure)?
            .interface(SERVICE)
            .map_err(failure)?
            .add_arg_path(self.collection())
            .map_err(failure)?
            .build();
        let owner = MatchRule::builder()
            .msg_type(message::Type::Signal)
            .sender(DBUS)
            .map_err(failure)?
            .interface(DBUS)
            .map_err(failure)?
            .member("NameOwnerChanged")
            .map_err(failure)?
            .add_arg(NAME)
            .map_err(failure)?
            .build();
        Ok(Changes(Mutex::new(vec![
            (self.signals(owner)?, Unavailable),
            (self.signals(collection)?, Locked),
        ])))
    }
}

pub(super) struct Changes(Mutex<Vec<(MessageStream, ProtectionError)>>);

impl Changes {
    pub(super) fn watch_item(&self, client: &Client, item: &OwnedObjectPath) -> Access<()> {
        let rule = MatchRule::builder()
            .msg_type(message::Type::Signal)
            .sender(client.owner.as_str())
            .map_err(failure)?
            .path(client.collection())
            .map_err(failure)?
            .interface(COLLECTION)
            .map_err(failure)?
            .add_arg_path(item.as_str())
            .map_err(failure)?
            .build();
        let stream = client.signals(rule)?;
        self.0
            .lock()
            .map_err(|_| Unavailable)?
            .push((stream, Locked));
        Ok(())
    }

    pub(super) fn check(&self) -> Access<()> {
        let mut streams = self.0.lock().map_err(|_| Unavailable)?;
        for (stream, error) in streams.iter_mut() {
            match block_on(future::poll_once(stream.next())) {
                None => {}
                Some(Some(Ok(_))) => return Err(*error),
                Some(_) => return Err(Unavailable),
            }
        }
        Ok(())
    }
}
