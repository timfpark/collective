# Using `collective-host`

Start at the [crate root](../../src/lib.rs) for re-exports. The linked Rust
`//!` and `///` comments describe the full contracts, options, and errors.

| Task | Entry point |
| --- | --- |
| [Set up a host, publish objects, or traverse a DAG](./host.md) | `Host` |
| [Rewrite paths in a new edition](./edit.md) | `Host::edit_dag` or the draft `DagNode` helpers |
| [Save commits, walk history, or enroll readers](./commit.md) | `Host::commit_edition` |
| [Follow or publish a living collection](./collection.md) | `Host::accept_policy_chain`, `Host::accept_head`, `Host::publish_head` |
| [Unpin editions and reclaim space](./retire.md) | `Host::retire_roots` |
| [Fetch or serve objects and shards over the peer protocol](./peer.md) | `PeerClient` and `HostPeerHandler` |
| [Replicate tracked roots and inspect progress](./replication.md) | `ReplicationConfig` |
| [Admit, replicate, repair, or release a shard](./shard.md) | `Host::admit_shard` and `ShardReplicationConfig` |

For shared state and transaction ordering, see the
[internal guide](../internal/README.md).
