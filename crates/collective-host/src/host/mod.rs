//! Runtime-neutral [`Host`] orchestration: local-first generic Merkle DAG
//! object writing and root publishing, local-first verified object fetching
//! and decoding, generic DAG path and subtree traversal, deterministic peer
//! failover, opportunistic budget-aware caching, and structured [`TaskGroup`]
//! lifecycle management (ADRs 0001, 0002, 0003, 0005, 0006, 0007, 0008, 0009,
//! and 0010).
//!
//! Per ADR 0003, [`Host`] is strictly schema-agnostic and never interprets
//! application entity schemas. Per ADR 0005, [`Host`] receives all five
//! runtime-neutral capabilities (`Clock`, `RngSource`, `TaskGroup`,
//! `PeerTransport`, `LocalStore`) via explicit dependency injection and never
//! inspects whether it is running inside the deterministic simulator or a
//! production binary.

mod access;
mod control;
mod publish;
mod read;
mod traversal;
mod types;

use std::collections::BTreeSet;
use std::fmt;
use std::future::Future;
use std::sync::{Arc, Mutex};

use collective_runtime::{
    CancellationToken, Clock, CryptoRngStream, Receiver, RngSource, RngStream, Semaphore,
    SpawnError, TaskGroup, TaskGroupHandle, TaskHandle, WaitIdleFuture, bounded_channel,
};
use collective_storage::LocalStore;
use collective_transport::{PeerHandler, PeerId, PeerTransport};

use crate::peer::{HostPeerHandler, PeerClient};
use crate::replication::{HostControlState, ReplicationEngine};
use crate::shard::state::ShardHostState;

pub use self::access::{
    AccessGrantBuilder, AccessGrantResolver, DraftAccessGrantBuilder, DraftAccessGrantResolver,
    PublishAccessEnvelope,
};
pub use self::types::{
    CachePolicy, DEFAULT_MAX_RETRIES_PER_PEER, DEFAULT_RETRY_BACKOFF_BASE,
    DEFAULT_RETRY_BACKOFF_MAX, DagPathOutcome, DagPathStep, DagSubtreeBytesOutcome,
    DagSubtreeOutcome, DagTraversalError, FetchedObjectBytes, HostCapabilities, HostConfig,
    ObjectEncryption, ObjectReadOutcome, PeerOrder, PublishError, PublishOptions,
    PublishedAccessEnvelope, PublishedBatch, PublishedDag, PublishedObject, ReadError,
    ReadTelemetry, ResolvedAccessEnvelope, RollbackFailure, RollbackOperation, StepError,
};

pub(crate) use self::publish::{
    MetadataMutation, dedup_cids, map_local_publish_decode_error, push_unique_object,
    sum_object_bytes,
};
pub(crate) use self::read::{RawSource, ReadCancel, ReadState, map_local_decode_error};
pub(crate) use self::traversal::ReachabilityIndex;

const RNG_TAG_PEER_ORDER: &str = "collective-host:peer-order";
const RNG_TAG_RETRY_BACKOFF: &str = "collective-host:retry-backoff";
const RNG_TAG_PUBLISH_CRYPTO: &str = "collective-host:publish";
const RNG_TAG_REPLICATION: &str = "collective-host:replication";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LifecycleState {
    Idle,
    Starting,
    Running,
    ShutDown,
}

/// Core runtime-neutral Collective host (ADRs 0001, 0002, 0003, 0005, 0006,
/// 0007, 0008, 0009, and 0010).
///
/// Orchestrates schema-agnostic local-first Merkle DAG object writing and root
/// publishing, local-first verified object fetch/decode and generic DAG
/// path/subtree traversal with deterministic peer failover and opportunistic
/// budget-aware caching, read-only inbound [`PeerHandler`] dispatch via
/// [`Host::peer_handler`], and structured background task lifecycle via
/// [`TaskGroup`].
pub struct Host {
    pub(crate) config: HostConfig,
    clock: Arc<dyn Clock>,
    rng: Arc<dyn RngSource>,
    peer_order_rng: Mutex<RngStream>,
    retry_backoff_rng: Mutex<RngStream>,
    publish_crypto_rng: Mutex<CryptoRngStream>,
    pub(crate) tasks: TaskGroup,
    pub(crate) store: Arc<dyn LocalStore>,
    pub(crate) storage_write_gate: Arc<Semaphore>,
    reconcile_gate: Arc<Semaphore>,
    pub(crate) reachability: Mutex<ReachabilityIndex>,
    pub(crate) transport: Arc<dyn PeerTransport>,
    peer_client: PeerClient<Arc<dyn PeerTransport>>,
    peer_handler: Arc<HostPeerHandler<Arc<dyn LocalStore>>>,
    pub(crate) known_peers: Arc<Mutex<Vec<PeerId>>>,
    pub(crate) control_state: Arc<HostControlState>,
    pub(crate) shard_state: Arc<ShardHostState>,
    replication_engine: Arc<ReplicationEngine>,
    replication_wake_rx: Mutex<Option<Receiver<()>>>,
    lifecycle: Mutex<LifecycleState>,
}

impl fmt::Debug for Host {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Host")
            .field("local_peer_id", &self.config.local_peer_id)
            .field("known_peers", &self.known_peers().len())
            .field("tracked_roots", &self.tracked_roots().len())
            .field("cache_policy", &self.config.cache_policy)
            .field("peer_order", &self.config.peer_order)
            .field("replication_enabled", &self.config.replication.is_some())
            .field("active_tasks", &self.tasks.active_tasks())
            .field("shut_down", &self.is_shut_down())
            .finish_non_exhaustive()
    }
}

impl Host {
    /// Construct a [`Host`] from `config` and the five injected runtime-neutral
    /// [`HostCapabilities`].
    #[must_use]
    pub fn new(mut config: HostConfig, capabilities: HostCapabilities) -> Self {
        let normalized_peers =
            normalize_known_peers(&config.local_peer_id, config.known_peers.iter().cloned());
        config.known_peers = normalized_peers.clone();
        if let Some(ref mut rep) = config.replication {
            rep.max_tracked_roots = rep.effective_max_tracked_roots();
        }

        let peer_order_rng = capabilities.rng.substream(RNG_TAG_PEER_ORDER);
        let retry_backoff_rng = capabilities.rng.substream(RNG_TAG_RETRY_BACKOFF);
        let publish_crypto_rng = capabilities.rng.crypto_stream(RNG_TAG_PUBLISH_CRYPTO);
        let replication_rng = capabilities.rng.substream(RNG_TAG_REPLICATION);

        let transport = capabilities.transport;
        let peer_client = PeerClient::new(Arc::clone(&transport))
            .with_bounds(config.bounds)
            .with_policy(config.policy)
            .with_default_timeout(config.request_timeout);

        let (wake_tx, wake_rx) = if config.replication.is_some() {
            let (tx, rx) = bounded_channel(1);
            (Some(tx), Some(rx))
        } else {
            (None, None)
        };

        let control_state = Arc::new(HostControlState::new(
            config.policy,
            config.replication.as_ref(),
            wake_tx,
        ));

        let peer_handler = Arc::new(
            HostPeerHandler::new(Arc::clone(&capabilities.store))
                .with_bounds(config.bounds)
                .with_policy(config.policy)
                .with_control_state(Arc::clone(&control_state)),
        );

        let initial_lifecycle = if capabilities.tasks.is_closed() {
            LifecycleState::ShutDown
        } else {
            LifecycleState::Idle
        };
        let storage_write_gate = Arc::new(Semaphore::new(1));
        let reconcile_gate = Arc::new(Semaphore::new(1));
        if capabilities.tasks.is_closed() {
            storage_write_gate.close();
            reconcile_gate.close();
        }

        let known_peers = Arc::new(Mutex::new(normalized_peers));
        let replication_cfg = config.replication.clone().unwrap_or_default();
        let replication_engine = Arc::new(ReplicationEngine::new(
            replication_cfg,
            config.request_timeout,
            config.max_retries_per_peer,
            config.retry_backoff_base,
            config.retry_backoff_max,
            config.peer_order,
            config.bounds,
            config.policy,
            Arc::clone(&capabilities.clock),
            replication_rng,
            Arc::clone(&capabilities.store),
            Arc::clone(&storage_write_gate),
            Arc::clone(&reconcile_gate),
            peer_client.clone(),
            Arc::clone(&known_peers),
            Arc::clone(&control_state),
        ));

        Self {
            config,
            clock: capabilities.clock,
            rng: capabilities.rng,
            peer_order_rng: Mutex::new(peer_order_rng),
            retry_backoff_rng: Mutex::new(retry_backoff_rng),
            publish_crypto_rng: Mutex::new(publish_crypto_rng),
            tasks: capabilities.tasks,
            store: capabilities.store,
            storage_write_gate,
            reconcile_gate,
            reachability: Mutex::new(ReachabilityIndex::default()),
            transport,
            peer_client,
            peer_handler,
            known_peers,
            control_state,
            shard_state: Arc::new(ShardHostState::new()),
            replication_engine,
            replication_wake_rx: Mutex::new(wake_rx),
            lifecycle: Mutex::new(initial_lifecycle),
        }
    }

    /// Return this host's local logical [`PeerId`].
    #[must_use]
    pub const fn peer_id(&self) -> &PeerId {
        &self.config.local_peer_id
    }

    /// Borrow the immutable [`HostConfig`] snapshot used to configure this
    /// host.
    #[must_use]
    pub const fn config(&self) -> &HostConfig {
        &self.config
    }

    /// Return the current deduplicated list of configured remote peers
    /// (excluding [`Self::peer_id`]).
    #[must_use]
    pub fn known_peers(&self) -> Vec<PeerId> {
        self.known_peers
            .lock()
            .expect("host known_peers lock poisoned")
            .clone()
    }

    /// Replace the configured remote peer list (automatically deduplicating
    /// entries and excluding [`Self::peer_id`]).
    pub fn set_known_peers(&self, peers: impl IntoIterator<Item = PeerId>) {
        let normalized = normalize_known_peers(&self.config.local_peer_id, peers);
        *self
            .known_peers
            .lock()
            .expect("host known_peers lock poisoned") = normalized;
    }

    /// Borrow the injected monotonic [`Clock`].
    #[must_use]
    pub fn clock(&self) -> &Arc<dyn Clock> {
        &self.clock
    }

    /// Borrow the injected scoped [`RngSource`].
    #[must_use]
    pub fn rng_source(&self) -> &Arc<dyn RngSource> {
        &self.rng
    }

    /// Borrow the injected [`LocalStore`].
    #[must_use]
    pub fn store(&self) -> &Arc<dyn LocalStore> {
        &self.store
    }

    /// Borrow the configured outbound [`PeerClient`].
    #[must_use]
    pub const fn peer_client(&self) -> &PeerClient<Arc<dyn PeerTransport>> {
        &self.peer_client
    }

    /// Return this host's read-only inbound [`PeerHandler`] for registration
    /// with simulated, HTTP, or Tor transports (ADR 0006, ADR 0007).
    #[must_use]
    pub fn peer_handler(&self) -> Arc<dyn PeerHandler> {
        Arc::clone(&self.peer_handler) as Arc<dyn PeerHandler>
    }

    /// Return a cloneable handle to this host's structured [`TaskGroup`].
    #[must_use]
    pub fn tasks(&self) -> TaskGroupHandle {
        self.tasks.handle()
    }

    /// Return the host's lifecycle [`CancellationToken`], cancelled
    /// synchronously when [`Self::shutdown`] (or a parent task group) closes.
    #[must_use]
    pub fn cancellation_token(&self) -> CancellationToken {
        self.tasks.cancellation_token()
    }

    /// Start the host lifecycle by spawning its structured lifecycle task
    /// (and, when [`HostConfig::replication`] is configured, the periodic
    /// background Stage 2 Merkle DAG replication and repair loop) into
    /// [`TaskGroup`].
    ///
    /// Calling `start` more than once while running is idempotent and returns
    /// `Ok(())`. Calling `start` after [`Self::shutdown`] returns
    /// [`SpawnError::Closed`].
    ///
    /// # Errors
    ///
    /// Returns [`SpawnError::Closed`] if the host or its injected
    /// [`TaskGroup`] has already been shut down.
    pub fn start(&self) -> Result<(), SpawnError> {
        {
            let mut state = self.lifecycle.lock().expect("host lifecycle lock poisoned");
            if self.tasks.is_closed() || *state == LifecycleState::ShutDown {
                *state = LifecycleState::ShutDown;
                return Err(SpawnError::Closed);
            }
            if *state == LifecycleState::Running || *state == LifecycleState::Starting {
                return Ok(());
            }
            *state = LifecycleState::Starting;
        }

        let wake_rx = self
            .replication_wake_rx
            .lock()
            .expect("host replication_wake_rx lock poisoned")
            .take();

        let spawn_result = if let Some(rx) = wake_rx {
            let engine = Arc::clone(&self.replication_engine);
            self.tasks
                .spawn_with_token(move |token| async move { engine.run_loop(token, rx).await })
        } else {
            self.tasks
                .spawn_with_token(|token| async move { token.cancelled().await })
        };

        let handle = match spawn_result {
            Ok(handle) => handle,
            Err(err) => {
                let mut state = self.lifecycle.lock().expect("host lifecycle lock poisoned");
                *state = LifecycleState::ShutDown;
                return Err(err);
            }
        };

        let mut state = self.lifecycle.lock().expect("host lifecycle lock poisoned");
        if self.tasks.is_closed() || *state == LifecycleState::ShutDown {
            *state = LifecycleState::ShutDown;
            drop(state);
            handle.abort();
            return Err(SpawnError::Closed);
        }
        *state = LifecycleState::Running;
        Ok(())
    }

    /// Spawn a background task scoped to this host's [`TaskGroup`].
    ///
    /// # Errors
    ///
    /// Returns [`SpawnError::Closed`] if the host has been shut down.
    pub fn spawn_background<F>(&self, future: F) -> Result<TaskHandle<F::Output>, SpawnError>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.tasks.spawn(future)
    }

    /// Spawn a background task receiving a child [`CancellationToken`] scoped
    /// to this host's [`TaskGroup`].
    ///
    /// # Errors
    ///
    /// Returns [`SpawnError::Closed`] if the host has been shut down.
    pub fn spawn_background_with_token<F, Fut>(
        &self,
        make_future: F,
    ) -> Result<TaskHandle<Fut::Output>, SpawnError>
    where
        F: FnOnce(CancellationToken) -> Fut,
        Fut: Future + Send + 'static,
        Fut::Output: Send + 'static,
    {
        self.tasks.spawn_with_token(make_future)
    }

    /// Return the number of currently active tasks owned by this host's
    /// [`TaskGroup`].
    #[must_use]
    pub fn active_background_tasks(&self) -> usize {
        self.tasks.active_tasks()
    }

    /// Return `true` if [`Self::start`] succeeded and the host has not been
    /// shut down.
    #[must_use]
    pub fn is_running(&self) -> bool {
        if self.tasks.is_closed() {
            return false;
        }
        let state = self.lifecycle.lock().expect("host lifecycle lock poisoned");
        *state == LifecycleState::Running
    }

    /// Return `true` if [`Self::shutdown`] (or a parent [`TaskGroup`]
    /// shutdown) has closed this host.
    #[must_use]
    pub fn is_shut_down(&self) -> bool {
        self.tasks.is_closed()
    }

    /// Synchronously shut down this host, cancelling its [`CancellationToken`]
    /// and immediately dropping all pending background tasks via
    /// [`TaskGroup::shutdown`].
    ///
    /// Idempotent across repeated calls.
    pub fn shutdown(&self) {
        {
            let mut state = self.lifecycle.lock().expect("host lifecycle lock poisoned");
            *state = LifecycleState::ShutDown;
        }
        self.storage_write_gate.close();
        self.reconcile_gate.close();
        self.tasks.shutdown();
    }

    /// Return a future that resolves once [`Self::active_background_tasks`]
    /// reaches zero.
    #[must_use]
    pub fn wait_idle(&self) -> WaitIdleFuture {
        self.tasks.wait_idle()
    }
}

fn normalize_known_peers(
    local_peer_id: &PeerId,
    peers: impl IntoIterator<Item = PeerId>,
) -> Vec<PeerId> {
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    for peer in peers {
        if &peer == local_peer_id {
            continue;
        }
        if seen.insert(peer.clone()) {
            out.push(peer);
        }
    }
    out
}
