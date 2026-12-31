# Peer requests and wire operations

Use [`PeerClient`](../../src/peer.rs) for typed requests to a logical peer.
`get_object` checks the raw bytes against the requested CID before parsing
the envelope. `IntegrityMismatch` implicates the peer; an unknown envelope
version or invalid envelope after verification does not.
`get_object_into_store` leaves flushing to the caller.

Register [`Host::peer_handler`](../../src/host/mod.rs) for inbound calls.
`HostPeerHandler` never lets a peer write, pin, delete, or flush local data.

## Exact public object reads

Select `FormatPolicy::DurableOnly` on `HostConfig` or `PeerClient` before
reading [public object v1](../../../../spec/formats/public-object-v1.md).
`PeerClient` stays generic over `PeerTransport` (so contract doubles can
inject raw response faults) and does not authenticate its transport; callers
must supply a verified public-direct `Reader` `RoutedSession` (never an
address-only backend) and a store set to the same profile. `RoutedSession`
rechecks server identity, route generation and live validity before writing
request bytes so unverified, expired or revoked routes fail without sending
the CID; real TLS + HTTP session binding and outbound route enforcement
belong to `#556`. `Host::fetch_object_bytes` checks locally first and can
cache the verified reply without understanding the application.

For an object-only share use [`Host::with_public_object_share`](../../src/collection/wire/share.rs).
Supply the host's public-direct session acceptor, limits and a live
permission for each confirmed `ShareResource::Object`. No listener starts.
Without this separate grant even a verified connection cannot read.
The handler returns a `RequestReply` that carries both the narrower per-CID
grant and concurrency slot through reply delivery or cancellation.
This path needs no collection ID and supports only
[`v1.object.get` with wire version `0x01`](../../../../spec/formats/public-object-read-v1.md).
It never negotiates or falls back to the preview.

## Public release reads

Start a [`PublicReleaseReader`](../../src/collection/wire/public/client.rs)
with the independently obtained public collection ID and a verification
budget. Keep it across checks and failures. Select `DurableOnly` and
call `PeerClient::get_public_release` with the peer, time, optional
minimum position and cancellation token. Supply an established
anonymous public-direct `Reader` session with the binary collection ID
as its local window tag. No address-only dispatch or fallback.

The [control operation](../../../../spec/formats/public-collection-read-v1.md)
fetches policies, endorsements and signed heads. Only verified steps
can trigger requests for predecessor evidence or [exact public commits](#exact-public-object-reads).
Inspect `proof()` for the signed floor, conflicts, proven head and
`proven_root()`. A missing commit can leave the floor ahead. Keep the
old selection on errors or `Stale`. Even success does not verify a
directory, move a reader, pin data or persist account state.

To offer one reviewed proof, pass its exact records to
[`PublicRelease::verify`](../../src/collection/wire/public/mod.rs).
Opt in with `Host::with_public_release_share`. Check the collection,
approved head hash and exact `ShareResource::PublicRelease` page on
every request. Grant each `ShareResource::Object` separately, including
any public commits required for catch-up. A parent mention does not
grant its bytes. No listing, history archive or future release is implied.

## Draft operations

The default `AllowDraft` selects `0x81` only. The
[wire codec](../../src/wire.rs) classifies data (`is_payload_operation`)
and control (`is_control_operation`) operations across the whole-DAG, living
collection and shard protocols:

| Operation | What the response means |
| --- | --- |
| `OP_GET_OBJECT` | Raw object bytes, with no outer frame or durability claim |
| `OP_HAS_OBJECT` | Durable presence of this object and, separately, completeness of its reachable graph |
| `OP_LIST_ROOTS` | Sorted tracked roots, not proof of possession |
| `OP_ANNOUNCE_ROOT` | Whether a root hint was accepted, not a storage commitment |

## Living collections

These four operations use the draft profile only. They do not implement
[public release reads](#public-release-reads).

Use [`Host::new_for_collection`](../../src/collection/wire/scope.rs) with a
collection signature verifier and `CollectionScope::new(id, pool)`. Supply
a [verified channel](../../../collective-transport/docs/external/README.md#use-a-scoped-connection)
using the collection ID's canonical bytes as the local window tag.
Private calls require an authorized introduction and current mutual
admission, not a configured peer list. Use a separate identity, transport
and store per privacy scope. `Host::new` does not enable these operations.

The default is outbound only. To serve, opt in with
[`with_share`](../../src/collection/wire/share.rs), a `SessionAcceptor`,
limits and a local decision for each operation and resource. Register
`peer_handler()` and keep the host alive. Anonymous public readers can
only fetch confirmed objects. A private blind helper can serve verified
bytes by CID without a read key. Revoke a resource grant to interrupt
its transfers or withdraw the listener to end the entire share.

Choose a peer explicitly. The [client](../../src/collection/wire/client.rs)
verifies replies before the caller decides whether to retain them:

- `get_policy_chain` returns exact policy objects and detached endorsements.
  Standalone clients and hosts verify the same [namespaced chains](./collection.md).
  Call `FetchedPolicyChain::accept` before using the accepted policy for
  `get_signed_head`. Pass the result to `Host::accept_head` for the
  [local rollback and conflict checks](./collection.md).
- `get_equivocation_proof` takes a head position, including a past one.
  Use `Host::accept_equivocation_proof` to retain it. `get_governance_conflict`
  takes a successor epoch; `FetchedGovernanceConflict::accept` retains the
  proof or disjoint fork without choosing a winner.

`MalformedResponse` warrants a peer penalty. `UnsupportedFormat` means the
local verifier cannot follow a format or schema, not that the peer sent a
rival policy.
No call discovers peers, broadcasts a head or confirms remote durability.

## Shard wire operations

The [`shard_wire`](../../src/shard_wire/mod.rs) module adds bare-`ShardId`
draft (`0x81`) operations: control calls (`OP_HAS_SHARD`, `OP_LIST_SHARDS`,
`OP_ANNOUNCE_SHARD`, `OP_GET_SHARD_DESCRIPTOR`, `OP_GET_MANIFEST_PAGE`) and
chunked bulk transfer (`OP_GET_SHARD_OBJECTS`).

- [`PeerClient` shard methods](../../src/shard_wire/client.rs) and
  `PeerShardFetchSource` enforce normative response caps before dialing,
  verify raw CID hashes first, reject unsolicited or duplicate streamed CIDs
  as peer faults, and surface post-CID publisher errors via
  `ShardPeerClientError` without penalizing honest peers.
- [`HostPeerHandler` shard dispatch](../../src/shard_wire/handler.rs)
  advertises a shard only when all four ADR 0014 claims hold (structurally
  complete and durably flushed) and rejects `OP_GET_SHARD_OBJECTS` requests
  for CIDs outside the shard manifest.
- The [archive calls](../../src/recovery/wire.rs) fetch one external
  `OP_GET_RECOVERY_RECORD` (control) or indexed `OP_GET_RECOVERY_FRAGMENT`
  (payload). They use the same local admission gate and never write to the
  serving host. Neither response is a replica announcement.
