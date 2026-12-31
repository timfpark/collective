# `collective-host` internals

The [crate root](../../src/lib.rs) re-exports the public interface. Several
modules implement methods on the same [`Host`](../../src/host/mod.rs).
Follow the operation below to find the state it shares and the tests that
exercise it.

| Implementation guide | Contract tests |
| --- | --- |
| [Write transactions and read caching](./host.md) | [Host orchestration](../../tests/host_orchestration/main.rs) |
| [First-peer search and introduction limits](./host.md#contact-policy) | [Scoped sessions](../../tests/host_orchestration/contacts.rs), [Incoming requests](../../tests/host_orchestration/contacts/incoming.rs) |
| [Contact history and key changes](./host.md#contact-history) | [Moves, rotations, retirement and crash recovery](../../tests/host_orchestration/contacts/history.rs) |
| [Path rewrites and reachability](./edit.md) | [DAG edits](../../tests/dag_edits_commits_retire/dag_edits.rs) |
| [Commit storage, history, and enrollment](./commit.md) | [Commit history](../../tests/commit_history/main.rs), [DAG and commit codecs](../../tests/dag_edits_commits_retire/codecs_and_security.rs) |
| [Living collection state and publication](./collection.md) | [Collection restarts and transitions](../../tests/collection.rs) |
| [Scoped collection wire exchange](./peer.md#living-collection-dispatch) | [Admission, paging and peer faults](../../tests/collection/wire.rs) |
| [Conflict quarantine, resolution and audit](./collection.md#conflict-evidence-and-review) | [Forks and recovery](../../tests/collection/conflicts.rs), [Resolution and warnings](../../tests/collection/resolution.rs) |
| [Retirement and garbage collection](./retire.md) | [Edition GC](../../tests/edition_gc.rs), [Commit chaining and retirement](../../tests/dag_edits_commits_retire/commits_and_retire.rs) |
| [Wire framing and peer dispatch](./peer.md) | [Peer protocol](../../tests/peer_protocol.rs), [Shard wire and replication](../../tests/shard_wire_and_replication.rs) |
| [Public object reads and consent](./peer.md) | [Public object read v1 conformance](../../tests/host_orchestration/public_object_read.rs) |
| [Public release verification and grants](./peer.md#public-release-dispatch) | [Control transcripts, proof gaps and grant isolation](../../tests/host_orchestration/public_collection_read.rs) |
| [Reconciliation and repair](./replication.md) | [Replication](../../tests/replication/main.rs) |
| [Shard admission, replication, and release](./shard.md) | [Shard admission](../../tests/shard_admission/main.rs), [Shard wire and replication](../../tests/shard_wire_and_replication.rs) |
| [Archival recovery](./shard.md#archival-recovery) | [Recovery and release](../../tests/shard_admission/recovery.rs), [Pool isolation](../../tests/collection/wire.rs) |

Keep single-crate tests on contract doubles. See the
[public guide](../external/README.md) for caller-facing behavior.
