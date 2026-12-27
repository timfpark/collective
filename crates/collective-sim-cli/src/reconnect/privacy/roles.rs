//! A separate mixed-host run so the extra traffic cannot change the paired
//! reconnect measurements. Keep the blind shares independent of the audit.

use std::collections::{BTreeMap, btree_map::Entry};
use std::sync::Arc;

use collective_host::{
    AccessGrantBuilder, AnnounceRootRequest, AnnounceRootResponse, DraftAccessGrantBuilder,
    GetObjectRequest, GetShardObjectsRequest, OP_ANNOUNCE_ROOT, OP_GET_OBJECT,
    OP_GET_SHARD_OBJECTS, decode_shard_object_stream_frame, encode_shard_object_stream_frame,
};
use collective_object::{
    AccessEnvelope, Cid, CompressionCodec, FormatPolicy, ManifestEntry, ObjectBounds, ObjectKey,
    ObjectRef, ShardBounds, ShardFormat, ShardId, WriteEncryption, build_shard,
    encode_access_envelope_object, encode_object, encode_object_ref,
};
use collective_runtime::{
    BoxFuture, Clock, CryptoRngStream, DeterministicRngExt, DurationNs, InstantNs, RngSource,
};
use collective_sim::{HostContext, SimLocalStore, Simulator, TraceFingerprint};
use collective_transport::{
    BoxChunkStream, Bytes, CallOptions, ClientRole, ClientWindow, ClientWindows, ContactScope,
    OperationId, PeerContext, PeerHandler, PeerTransport, RoutedSession, SessionAcceptor,
    SessionQuery, StreamOptions, TransportError,
};

use super::{Activity, Channels, Error, Evidence, Network, Notice, Rules, Statements, Window};
use crate::reconnect::evidence::{Change, peer};
use crate::reconnect::network::{Connector, Contact, Service};
use crate::reconnect::{CEDAR, END, FEED_ADDRESS, FORWARDER, LAST_ADDRESS, OLD_ADDRESS, TENANT};
use crate::runner::seed_store_objects;

const TOR: ContactScope = ContactScope::PublicTorOnly;
const SCOPES: [ContactScope; 5] = [
    ContactScope::PublicDirect,
    TOR,
    TOR,
    ContactScope::Private(7),
    ContactScope::Private(8),
];
const IDLE: DurationNs = DurationNs::from_secs(6);
const DRAFT: FormatPolicy = FormatPolicy::AllowDraft;

#[derive(Clone)]
pub(super) struct Edition {
    pub scope: ContactScope,
    pub entry: Cid,
    pub shard: ShardId,
    pub cids: Vec<Cid>,
}

type Objects = Vec<(Cid, Arc<[u8]>)>;

fn edition(
    scope: ContactScope,
    rng: &mut CryptoRngStream,
    keys: &mut Vec<ObjectKey>,
) -> Result<(Edition, Objects), Error> {
    let mut objects = Objects::new();
    let bounds = &ObjectBounds::DRAFT_DEFAULT;
    let mut write = |links: &[Cid], bytes: &[u8]| -> Result<ObjectRef, Error> {
        let key =
            (scope != ContactScope::PublicDirect).then(|| ObjectKey::from_array(rng.fill_array()));
        let encryption = match &key {
            None => WriteEncryption::None,
            Some(key) => WriteEncryption::DraftAeadV1 {
                key,
                nonce: rng.fill_array(),
            },
        };
        let (cid, raw) = encode_object(
            links,
            bytes,
            CompressionCodec::NONE,
            encryption,
            bounds,
            DRAFT,
        )?
        .into_parts();
        objects.push((cid.clone(), Arc::from(raw)));
        Ok(match key {
            None => ObjectRef::public(cid),
            Some(key) => {
                keys.push(key.clone());
                ObjectRef::keyed(cid, key)
            }
        })
    };
    let child = write(&[], b"archive page")?;
    let root = write(
        std::slice::from_ref(child.cid()),
        &encode_object_ref(&child),
    )?;
    let entry = if matches!(scope, ContactScope::Private(_)) {
        let recipient = ObjectKey::from_array(rng.fill_array());
        keys.push(recipient.clone());
        let slots = DraftAccessGrantBuilder::new([recipient]).build_slots(&root, rng)?;
        let envelope = AccessEnvelope::new(root.cid().clone(), slots, vec![], None)?;
        let (cid, raw) =
            encode_access_envelope_object(&envelope, CompressionCodec::NONE, bounds, DRAFT)?
                .into_parts();
        objects.push((cid.clone(), Arc::from(raw)));
        cid
    } else {
        root.cid().clone()
    };
    objects.sort_by(|a, b| a.0.cmp(&b.0));
    let entries = objects
        .iter()
        .map(|(cid, raw)| ManifestEntry::new(cid.clone(), raw.len() as u64))
        .collect::<Result<Vec<_>, _>>()?;
    let shard = build_shard(
        ShardFormat::DRAFT_V1,
        entries,
        [entry.clone()],
        [],
        &ShardBounds::DRAFT_DEFAULT,
        DRAFT,
    )?;
    let cids = objects.iter().map(|(cid, _)| cid.clone()).collect();
    Ok((
        Edition {
            scope,
            entry,
            shard: shard.shard_id().clone(),
            cids,
        },
        objects,
    ))
}

/// Only the listener's own inventory and flushed store. No read keys, pool
/// rosters, physical host IDs or expected request sequence.
struct Share {
    listener: SessionAcceptor,
    store: SimLocalStore,
    inventory: Vec<Edition>,
}

impl Share {
    fn get(&self, cid: &Cid) -> Result<Bytes, TransportError> {
        let raw = self
            .store
            .get_durable_object(cid)
            .ok_or(TransportError::NotFound)?;
        cid.verify_raw_bytes(&raw)
            .map_err(|_| TransportError::Rejected)?;
        Ok(Bytes::from_owner(raw))
    }
}

impl PeerHandler for Share {
    fn handle_request<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        bytes: Bytes,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        Box::pin(async move {
            let role = ctx.admitted_by(&self.listener)?.client_role();
            if role == ClientRole::Publisher && op == OP_ANNOUNCE_ROOT {
                let hint =
                    AnnounceRootRequest::decode(&bytes).map_err(|_| TransportError::Rejected)?;
                return Ok(AnnounceRootResponse::new(
                    self.inventory.iter().any(|e| &e.entry == hint.root_cid()),
                )
                .encode());
            }
            if role == ClientRole::Reader && op == OP_GET_OBJECT {
                let req = GetObjectRequest::decode(&bytes).map_err(|_| TransportError::Rejected)?;
                if self.inventory.iter().any(|e| e.cids.contains(req.cid())) {
                    return self.get(req.cid());
                }
            }
            Err(TransportError::Rejected)
        })
    }

    fn handle_stream<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        bytes: Bytes,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        Box::pin(async move {
            let role = ctx.admitted_by(&self.listener)?.client_role();
            let req =
                GetShardObjectsRequest::decode(&bytes).map_err(|_| TransportError::Rejected)?;
            if role != ClientRole::Reader
                || op != OP_GET_SHARD_OBJECTS
                || !self
                    .inventory
                    .iter()
                    .any(|e| &e.shard == req.shard_id() && e.cids == req.cids())
            {
                return Err(TransportError::Rejected);
            }
            let chunks = req
                .cids()
                .iter()
                .map(|cid| {
                    self.get(cid)
                        .map(|raw| encode_shard_object_stream_frame(cid, &raw))
                })
                .collect::<Vec<_>>();
            Ok(BoxChunkStream::from_chunks(chunks))
        })
    }
}

struct Owner {
    ctx: HostContext,
    clock: Arc<dyn Clock>,
    windows: ClientWindows,
    connectors: BTreeMap<ContactScope, Connector>,
    docs: Arc<Statements>,
    channels: Arc<Channels>,
}

struct Live {
    _contact: Contact,
    _window: ClientWindow,
    session: RoutedSession,
}

impl Owner {
    fn new(ctx: HostContext, docs: &Arc<Statements>, channels: &Arc<Channels>) -> Self {
        let clock = ctx.clock_arc();
        let windows = ClientWindows::new(
            clock.clone(),
            ctx.boot_rng_source().crypto_stream("shared-role-windows"),
            DurationNs::from_secs(30),
            IDLE,
        );
        Self {
            ctx,
            clock,
            windows,
            connectors: BTreeMap::new(),
            docs: docs.clone(),
            channels: channels.clone(),
        }
    }

    async fn open(
        &mut self,
        notice: &Notice,
        data: &Edition,
        role: ClientRole,
        log: &mut Vec<Window>,
    ) -> Result<Live, Error> {
        let activity = match role {
            ClientRole::Reader => Activity::Read(data.clone()),
            ClientRole::Publisher => Activity::Publish(data.clone()),
        };
        log.push(Window::new(self.ctx.host_id(), notice, activity));
        let contact = Contact::new(self.clock.clone(), &self.docs, notice)?;
        let server = contact.route.peer();
        let client = match self.connectors.entry(server.scope) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => entry.insert(Connector::new(
                &self.ctx,
                self.clock.clone(),
                server.scope,
                &self.channels,
            )?),
        };
        let collection = data.entry.as_canonical_bytes();
        let window = match role {
            ClientRole::Reader => self.windows.reader(collection, server),
            ClientRole::Publisher => self.windows.publication(collection, server),
        };
        let session = client.open(&contact.route, &window, END).await?;
        if !session.matches(SessionQuery {
            scope: server.scope,
            peer: &server.peer_id,
            collection,
            role,
        }) {
            return Err("session does not match local role or collection".into());
        }
        Ok(Live {
            _contact: contact,
            _window: window,
            session,
        })
    }
}

impl Live {
    async fn read(&self, data: &Edition) -> Result<BoxChunkStream, Error> {
        let peer = &self.session.verified().server().peer_id;
        let bytes = self
            .session
            .request(
                peer,
                OP_GET_OBJECT,
                GetObjectRequest::new(data.entry.clone()).encode(),
                CallOptions::default(),
            )
            .await?;
        data.entry.verify_raw_bytes(&bytes)?;
        let request =
            GetShardObjectsRequest::from_canonical(data.shard.clone(), data.cids.clone())?;
        Ok(self
            .session
            .open_stream(
                peer,
                OP_GET_SHARD_OBJECTS,
                request.encode(),
                StreamOptions::default(),
            )
            .await?)
    }

    async fn publish(&self, data: &Edition) -> Result<(), Error> {
        let peer = &self.session.verified().server().peer_id;
        let reply = self
            .session
            .request(
                peer,
                OP_ANNOUNCE_ROOT,
                AnnounceRootRequest::new(data.entry.clone()).encode(),
                CallOptions::default(),
            )
            .await?;
        if !AnnounceRootResponse::decode(&reply)?.accepted() {
            return Err("publication hint declined".into());
        }
        Ok(())
    }
}

async fn drain(mut stream: BoxChunkStream, data: &Edition) -> Result<(), Error> {
    for cid in &data.cids {
        let bytes = stream.next_chunk().await.ok_or("missing object chunk")??;
        let frame = decode_shard_object_stream_frame(
            &bytes,
            ObjectBounds::DRAFT_DEFAULT.max_raw_object_bytes,
        )?;
        if frame.cid() != cid {
            return Err("unexpected stream object".into());
        }
        cid.verify_raw_bytes(frame.raw_bytes())?;
    }
    if stream.next_chunk().await.is_some() {
        return Err("unexpected extra chunk".into());
    }
    Ok(())
}

pub(super) fn exercise(
    network: &Network,
    seed: u64,
) -> Result<(Rules, Evidence, TraceFingerprint), Error> {
    let mut sim = Simulator::with_seed(seed);
    let tap = super::start(&mut sim);
    let config = network
        .config
        .clone()
        .with_max_concurrent_inbound(4)
        .with_max_concurrent_outbound(4);
    let cedar = sim.add_host(config.clone())?;
    let pine = sim.add_host(config.clone())?;
    let oak = sim.add_host(config)?;
    let mut docs = Statements::new(&peer(TOR, CEDAR));
    let mut issue = |scope, slot, address| {
        docs.issue(
            &peer(scope, slot),
            1,
            InstantNs::ZERO,
            END,
            Change::Contact(address),
        )
    };
    let direct = issue(SCOPES[0], CEDAR, OLD_ADDRESS);
    let tor = issue(TOR, CEDAR, OLD_ADDRESS);
    let a = issue(SCOPES[3], CEDAR, OLD_ADDRESS);
    let b = issue(SCOPES[4], CEDAR, OLD_ADDRESS);
    let first = issue(TOR, FORWARDER, FEED_ADDRESS);
    let second = issue(TOR, TENANT, LAST_ADDRESS);
    let docs = Arc::new(docs);
    let channels = Channels::new(vec![a.body().subject.clone(), b.body().subject.clone()]);
    let mut rules = Rules::new(docs.clone());
    rules
        .members
        .insert(SCOPES[3], vec![cedar.host_id(), pine.host_id()]);
    rules
        .members
        .insert(SCOPES[4], vec![cedar.host_id(), oak.host_id()]);
    let mut rng = sim.scenario_rng().crypto_stream("shared-role-objects");
    let mut objects = Vec::new();
    for scope in SCOPES {
        let (data, raw) = edition(scope, &mut rng, &mut rules.keys)?;
        rules.editions.push(data);
        objects.push(raw);
    }
    let mut services = Vec::new();
    for (ctx, notices) in [
        (&cedar, vec![&direct, &tor, &a, &b]),
        (&pine, vec![&first]),
        (&oak, vec![&second]),
    ] {
        let mut held = Vec::new();
        for notice in notices {
            let scope = notice.body().subject.scope;
            let mut inventory = Vec::new();
            for (i, data) in rules
                .editions
                .iter()
                .enumerate()
                .filter(|(_, e)| e.scope == scope)
            {
                held.extend(objects[i].clone());
                inventory.push(data.clone());
            }
            rules.listeners.push((ctx.host_id(), notice.clone()));
            services.push(Service::with_handler(
                ctx,
                &docs,
                &channels,
                notice,
                |listener| {
                    Arc::new(Share {
                        listener,
                        store: ctx.store().clone(),
                        inventory,
                    })
                },
            )?);
        }
        let store = ctx.store().clone();
        let pin = (ctx.host_id() == cedar.host_id()).then(|| rules.editions[1].entry.clone());
        sim.block_on(async move { seed_store_objects(&store, &held, pin.as_slice()).await })??;
    }

    let mut library = Owner::new(cedar.clone(), &docs, &channels);
    let mut branch = Owner::new(pine, &docs, &channels);
    let mut other = Owner::new(oak, &docs, &channels);
    let data = rules.editions.clone();
    rules.windows = sim.block_on(async move {
        let mut log = Vec::new();
        // Hold both streams open while Cedar publishes twice to the same
        // destination and once to another peer, all on the same machines.
        let inbound = branch
            .open(&tor, &data[1], ClientRole::Reader, &mut log)
            .await?;
        let incoming = inbound.read(&data[1]).await?;
        let mut reader = library
            .open(&first, &data[1], ClientRole::Reader, &mut log)
            .await?;
        let outgoing = reader.read(&data[1]).await?;
        for target in [&first, &first, &second] {
            let publisher = library
                .open(target, &data[1], ClientRole::Publisher, &mut log)
                .await?;
            publisher.publish(&data[1]).await?;
        }
        drain(incoming, &data[1]).await?;
        drain(outgoing, &data[1]).await?;
        // Collection switch, explicit reset, idle expiry, destination switch.
        for (i, target) in [&first, &first, &first, &second].into_iter().enumerate() {
            match i {
                1 => library.windows.reset_reader(),
                2 => library.clock.sleep(IDLE).await,
                _ => {}
            }
            let next = library
                .open(target, &data[2], ClientRole::Reader, &mut log)
                .await?;
            if reader.session.verified().check().is_ok() {
                return Err("superseded reader session remained usable".into());
            }
            reader = next;
            drain(reader.read(&data[2]).await?, &data[2]).await?;
        }
        for (owner, target, i) in [(&mut branch, &direct, 0), (&mut other, &b, 4)] {
            let session = owner
                .open(target, &data[i], ClientRole::Reader, &mut log)
                .await?;
            drain(session.read(&data[i]).await?, &data[i]).await?;
        }
        let private = branch
            .open(&a, &data[3], ClientRole::Reader, &mut log)
            .await?;
        drain(private.read(&data[3]).await?, &data[3]).await?;
        Ok::<_, Error>(log)
    })??;
    drop(services);
    sim.run_until_stalled()?;
    crate::reconnect::audit::check_stores(&sim, cedar.host_id(), &rules.editions[1].entry)?;
    Ok((
        rules,
        Evidence::take(&mut sim, &channels, tap)?,
        sim.trace_fingerprint(),
    ))
}
