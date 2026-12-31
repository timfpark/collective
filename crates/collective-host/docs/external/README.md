# Using `collective-host`

Start at the [crate root](../../src/lib.rs) for re-exports. The linked Rust
`//!` and `///` comments describe the full contracts, options, and errors.

| Task | Entry point |
| --- | --- |
| [Set up a host, publish objects, or traverse a DAG](./host.md) | `Host` |
| [Find a first peer in one pool (experiment)](./host.md#find-a-first-peer) | `Host::contact_policy` and `ContactPolicy::search` |
| [Remember a serving key across restarts (experiment)](./host.md#remember-a-serving-key) | `Host::contact_history` |
| [Rewrite paths in a new edition](./edit.md) | `Host::edit_dag` or the draft `DagNode` helpers |
| [Save commits, walk history, or enroll readers](./commit.md) | `Host::commit_edition` |
| [Inspect a saved edition without contacting peers](./commit.md#local-only-reads) | `Host::local_reader` |
| [Fetch or authorize exact public v1 objects](./peer.md#exact-public-object-reads) | `Host::fetch_object_bytes` and `Host::with_public_object_share` |
| [Verify or offer one public v1 release](./peer.md#public-release-reads) | `PublicReleaseReader`, `PeerClient::get_public_release` and `Host::with_public_release_share` |
| [Follow or publish a living collection](./collection.md) | `Host::accept_policy_chain`, `Host::accept_head`, `Host::publish_head` |
| [Exchange draft policies, heads and proofs](./peer.md#living-collections) | `Host::new_for_collection` and `PeerClient` |
| [Resolve competing heads or review a supersession](./collection.md#resolving-competing-heads) | `Host::prepare_head_resolution`, `Host::audit_conflict_resolution` |
| [Unpin editions and reclaim space](./retire.md) | `Host::retire_roots` |
| [Fetch or serve objects and shards over the peer protocol](./peer.md) | `PeerClient` and `HostPeerHandler` |
| [Replicate tracked roots and inspect progress](./replication.md) | `ReplicationConfig` |
| [Admit, replicate, repair, or release a shard](./shard.md) | `Host::admit_shard` and `ShardReplicationConfig` |
| [Store, recover or release archival fragments](./recovery.md) | `Host::archive_shard`, `Host::recovery` and `Host::release_recovery` |

For shared state and transaction ordering, see the
[internal guide](../internal/README.md).
