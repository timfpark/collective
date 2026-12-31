# collective-host

- **Kind:** `implementation`
- **Runtime:** `deterministic`
- **Workspace dependencies:** `collective-object`, `collective-runtime`,
  `collective-storage`, `collective-transport`

## Responsibility

`collective-host` coordinates local-first reads, writes, edits, commits, and
publication over immutable Merkle directed acyclic graphs (DAGs). It keeps
[living collection heads](./docs/external/collection.md) separate from
offline commits and the last readable edition. It exchanges policies, heads,
and proofs with [peers in the collection's scope](./docs/external/peer.md#living-collections)
and lets authorized editors reconcile and audit competing heads. `Host`
uses injected runtime, storage, and transport capabilities, so the same
protocol runs in simulation without depending on the simulator
([ADR 0007](../../docs/adrs/0007-workspace-layout-and-dependency-rules.md)).
Experiments can [find a first peer](./docs/external/host.md#find-a-first-peer)
and [remember a serving key](./docs/external/host.md#remember-a-serving-key)
across test-store restarts without changing the host's configured peers or
volunteering to serve. Scoped endpoints require a verified connection and
explicit permission for each resource, even for presence queries.
The public v1 peer operations check [exact object reads](./docs/external/peer.md#exact-public-object-reads)
and [signed release evidence](./docs/external/peer.md#public-release-reads)
under separate grants, independently of the draft protocols.

The host is schema-agnostic. Readers interpret application payloads. When
serving peers, replicating objects or shards, repairing replicas, or
collecting garbage, the host uses bare content identifiers (`Cid`,
`ShardId`) and visible links, never keys
([ADR 0003](../../docs/adrs/0003-storage-objects-and-application-entities.md)).
Full copies remain the default. [Experimental recovery](./docs/external/recovery.md)
can rebuild a shard from independently verified archival fragments.

- [Using the host](./docs/external/README.md)
- [Module layout and implementation invariants](./docs/internal/README.md)
