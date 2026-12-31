# Host setup, writes, and verified reads

Pass [`HostConfig` and `HostCapabilities`](../../src/host/types.rs) to
[`Host::new`](../../src/host/mod.rs). Supply the clock, randomness, task
group, peer transport, and local store. Register `peer_handler()` with the
transport. `start` runs configured background work; `shutdown` cancels it.

## Save or publish

Host authoring and batch publication remain draft-only. Selecting
`DurableOnly` for verification does not enable durable writes, even for
objects already encoded by the [format library](../../../collective-object/README.md).
It enables [exact public reads](./peer.md#exact-public-object-reads),
not permission to serve.

- [`encode_object`](../../src/host/publish.rs) takes sorted, unique child
  CIDs and opaque payload bytes without writing. `write_object` and
  `write_objects` save locally and flush before returning. On failure,
  `PublishError::IncompleteRollback` identifies any failed cleanup steps.
- `publish_dag` checks the root `ObjectRef` against the batch or local store.
  Supply an [`AccessGrantBuilder`](../../src/host/access.rs) to wrap a keyed
  root, or use `publish_access_envelope` for the envelope alone. Automatic
  [tracking](./replication.md) makes only the outer root discoverable after
  flush. This does not confirm any remote copies.
- [Access envelopes](../../../../spec/formats/draft-namespaced-access-envelope-v0.md)
  bind the target CID without exposing its key. Validate the envelope's
  schema, nesting and links before consulting the grant resolver.

## Choose a read

- For **local-only** access, use [`Host::local_reader`](./commit.md#local-only-reads).
  Its `fetch_object_bytes` and `read_object` perform the same checks as
  below, but a miss returns `ReadError::UnavailableLocally` without any
  peer lookup. Corrupt local data and unsupported formats remain errors
  distinct from a miss.
- [`Host::fetch_object_bytes`](../../src/host/read.rs) checks local storage first,
  then tries known peers. It verifies the bytes against the CID before
  parsing the envelope. `ReadError::UnavailableLocally` does not mean the
  object is missing from the DAG.
- `Host::with_read_peer_hints` optionally prioritizes known providers on a
  local miss. A lookup can use the traversal's first CID, previous provider
  and per-read routing cache. It can also supply an [archive route](./recovery.md)
  after preferred copies fail. It cannot add peers, exclude fallback peers
  or bypass verification.
- `read_object` also decodes the payload using a public or keyed `ObjectRef`.
  `read_object_via_envelope` first resolves the grant. In both cases the
  caller must [check the entity's required links](../../../collective-object/docs/external/README.md).
  `encode_object` labels the supplied bytes as namespaced (`0x82`).
  Use [`encode_dag_node`](./edit.md) to build a complete node payload.
- Use [`resolve_dag_path`](../../src/host/traversal.rs) or
  `traverse_dag_subtree` to validate the entity and select children in a
  callback before caching. `fetch_dag_subtree_bytes` follows visible links
  alone, without read keys. The `_with_cancel` variants accept a caller
  cancellation token.

## Find a first peer

For [ADR 0020](../../../../docs/adrs/0020-joining-bootstrap-and-network-membership.md)
experiments, create a separate [`Host::contact_policy`](../../src/contact/search.rs)
for each reader and pool. Supply local, link and invitation restrictions,
explicit budgets and [admission and session doubles](../../src/contact/mod.rs).
After a local miss, call `search` with hints grouped by independent source
and the number of neighbors wanted. Keep the policy to try still-valid
contacts on return. Cancel its withdrawal token to leave.

`SearchReport` distinguishes no contact, denied admission, cancellation
and a verified session. A neighbor is a lead, not permission to fetch,
evidence of holdings or a successful join. Neither `known_peers` nor
`ReadPeerHints` changes. Reading starts no listener, donation or sharing.
[`Host::introducer`](../../src/contact/incoming.rs) is a separate opt-in
role for answering requests about willing peers. Neither role adds a
transport or changes the loopback preview.

## Remember a serving key

For [ADR 0021](../../../../docs/adrs/0021-scoped-peer-identities.md)
experiments, open [`Host::contact_history`](../../src/contact/history/metadata.rs)
for one pool and serving role. Keep its `Recovery` checkpoint outside the
test-store backup. Use `New` only on first use. A stale backup or an
uncertain checkpoint cannot establish the last issued revision.

- [`introduce`](../../src/contact/history/mod.rs) needs independent
  fingerprint confirmation. Supply trusted time, including elapsed time
  offline, or report `Freshness::Unavailable`. After clock loss, wait for
  trustworthy time and newly issued evidence.
- [`receive`](../../src/contact/history/changes.rs) checks signed moves,
  rotations and withdrawals. After eviction or restart, present the signed
  contact again. Pass `resolve`'s `Route::session_route()` to the
  [scoped router](../../../collective-transport/docs/external/README.md#use-a-scoped-connection).
  A successor needs its own contact, live proof and admission.
- `consent_to_serve` is an explicit local choice. `issue` passes a local
  update to the emitter only after flush. `stop_serving` cancels consent
  immediately, including sessions using the issued `serving_route`.
  Restarting never restores consent. Use `retire` on loss or suspected
  compromise, not a timeout.

These are injected checks and local metadata, not key storage, a live
handshake or a change to the public, in-memory loopback preview.
