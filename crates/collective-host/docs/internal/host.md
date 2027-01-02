# Serializing writes and caching reads

[`Host::new`](../../src/host/mod.rs) wires the shared store, peer handler,
replication engine, and shard replication engine from
[injected capabilities](../../src/host/types.rs). `Host::start` spawns
configured background loops; `reconcile_gate` and `shard_reconcile_gate`
serialize their passes separately, while the single permit on
`storage_write_gate` prevents a concurrent flush from making a half-finished
publish durable.

## Write transaction

1. In [`publish.rs`](../../src/host/publish.rs), validate the root before
   building [access grants](../../src/host/access.rs). For automatic
   tracking, reserve space for the outer root before writing.
2. Call `write_pin_metadata_cache_and_flush_locked` with the permit held.
   Write objects, pins, metadata, then optional staged cache entries.
   Update reachability and commit the tracking reservation only on success.
3. On failure, `fail_publish_with_rollback` removes new metadata, new pins,
   then new objects before restoring old metadata. Preserve existing pins
   and report cleanup failures as `PublishError::IncompleteRollback`.

## Read session

[`ReadState`](../../src/host/read.rs) shares telemetry, peer exclusions, and
cache guards across a [traversal](../../src/host/traversal.rs). `LocalReader`
starts each operation with local-only state. In `resolve_raw_object`, stop
on a local miss **before** recovery, peer selection or hints. Never change
the host's peer list to enforce this. The [local read tests](../../tests/host_orchestration/local_reads.rs)
keep a complete peer available and count both hints and transport calls.

Run the reader callback before caching: `StepError::InvalidObject` blocks
insertion.
Cache writes and the final durable flush take the gate separately. Respect
outstanding shard reservations when checking available space.

Optional `ReadPeerHints` run only after a local miss. Keep their block cache
scoped to one traversal, and sort eligible peers stably after normal peer
ordering and taint exclusion. Cancellation ends the lookup; an advice
timeout leaves the original order intact.

## Contact policy

- [`contact`](../../src/contact/mod.rs) fixes one pool before consulting
  contacts. Route safety, owner consent and admission are local checks.
  Keep this experiment out of host startup, reads and replication.
- [`search`](../../src/contact/search.rs) mixes supplied and saved contacts.
  Descendants inherit the original source's limits. Reserve bytes, queue
  slots and time before each [round](../../src/contact/search/attempt.rs).
  Check the live binding and admission before asking for referrals and
  again before accepting them. Cache reachability, never a session.
- [`incoming`](../../src/contact/incoming.rs) admits and charges each request
  before sampling volunteers. Bound work per caller and overall, keeping room for
  anonymous public readers. `IncomingSession` lets the discovery experiment
  supply its own caller checks without issuing collection credentials.
  Withdrawal cancels only that role; host shutdown cancels both.

## Contact history

- [`metadata`](../../src/contact/history/metadata.rs) keeps one bounded
  `peer.contact_history` row per pool and role. Check the independent
  digest against the durable row under the host write permit. Flush the
  clock, revision and body IDs, conflicts, retired keys and lineage together.
  A failed or interrupted write cancels live work and leaves recovery
  uncertain. The digest is local, never an edition or a peer message.
- [`changes`](../../src/contact/history/changes.rs) delegates moves to
  [the transport verifier](../../../collective-transport/src/contact.rs).
  Check both signatures on the same next step. Any valid conflicting
  statement at the same revision—across contact, withdrawal and rotation
  purposes—freezes the active key or suspends the live end of a rotated
  lineage, even after another rotation.
- [`history`](../../src/contact/history/mod.rs) uses the transport's
  live generation for both attempt cancellation and session checks.
  Serving routes additionally require the local consent token. Only
  the time of verified service follows a proven
  rotation. Never copy sessions, permissions, balances or replica claims.
  Multiple names are not evidence of independent storage.
