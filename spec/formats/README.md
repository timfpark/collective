# Published format specifications

This directory holds published, byte-level format specifications and canonical
identifier registries for Collective's immutable editions. Specifications here
are the sole source of truth for stored bytes and must not rely on Rust type
definitions or serialization library defaults
([ADR 0004](../../docs/adrs/0004-implementation-language-and-stored-formats.md),
[ADR 0009](../../docs/adrs/0009-self-describing-cids-and-composable-codecs.md)).

## Peer protocol

[Public object read v1](./public-object-read-v1.md) (`v1.object.get`)
and [public collection read v1](./public-collection-read-v1.md)
(`v1.collection.release.get`) use peer wire version `0x01` with
separate grants. The [registry](./public-object-read-v1.md#operation-and-peer-wire-registry)
is independent of every stored format below. The preview still uses
draft `0x81`.

The [loopback binding candidate](./candidate-loopback-v1.md) proposes
how to confirm a server and its current contact inside TLS **before**
HTTP. Its [offline examples](../vectors/candidate-loopback-v1/README.md)
are unqualified. No assignment, listener or change to `v1.object.get`.

## Specifications

| Specification | Stability | Scope |
| --- | --- | --- |
| [`public-object-v1.md`](./public-object-v1.md) | Frozen durable | Public SHA-256 CIDs, envelopes, links, tagged references, identity transformations and namespaced serialization |
| [`public-history-v1.md`](./public-history-v1.md) | Frozen durable | Public commits with bare parent mentions and separate history indexes with required archive links |
| [`public-collection-v1.md`](./public-collection-v1.md) | Frozen durable | Collection identity, policy succession, signed public numbers and commit targets, replay and conflict rules |
| [`public-filesystem-v1.md`](./public-filesystem-v1.md) | Frozen on human-approved merge only | Adaptive directories, Gear parts, flat and indexed files, proofs and exact history independence on public object v1 |
| [`draft-object-v0.md`](./draft-object-v0.md) | Unstable / non-durable draft (`0x80..=0xFE`) | Stage 1–2 simulation binary/text `Cid`, `ObjectEnvelope`, `PayloadCodecHeader`, `ObjectRef`, draft codec stages, and six-step pipeline |
| [`draft-entity-v0.md`](./draft-entity-v0.md) | Unstable / non-durable draft (`0x82` serialization) | Namespaced application entity prefix, exact version selection and child reference checks |
| [`draft-namespaced-library-v0.md`](./draft-namespaced-library-v0.md) | Simulation only (`0x82` serialization) | Library `collection`, `book` and `page` v1, repeated references and non-required mentions |
| [`draft-file-v0.md`](./draft-file-v0.md) | Unstable / non-durable draft (`0x82` serialization) | Inline files, ordered file parts and bounded data leaves |
| [`draft-file-cutoffs-v0.md`](./draft-file-cutoffs-v0.md) | Simulation only (`0x82` serialization) | Separate `file` versions for 1 and 16 KiB inline cutoffs |
| [`draft-file-index-v0.md`](./draft-file-index-v0.md) | Simulation only (`0x82` serialization) | Bounded public file indexes with fixed or content-anchored groups |
| [`draft-directory-v0.md`](./draft-directory-v0.md) | Unstable / non-durable draft (`0x82` serialization) | Bounded directories, portable names, entry order and required child references |
| [`draft-ordered-directory-v0.md`](./draft-ordered-directory-v0.md) | Simulation only (`0x82` serialization) | Ordered directory leaves, authenticated ranges and canonical index levels |
| [`draft-prefix-directory-v0.md`](./draft-prefix-directory-v0.md) | Simulation only (`0x82` serialization) | Hash-prefix directory indexes, collision leaves and checked name routes |
| [`draft-namespaced-commit-v0.md`](./draft-namespaced-commit-v0.md) | Simulation only (`0x82` serialization) | Core `commit` v1, `CommitParentRef`, `CommitAuthor`, bounds and schema-bound author transcript |
| [`draft-namespaced-history-index-v0.md`](./draft-namespaced-history-index-v0.md) | Simulation only (`0x82` serialization) | Core `history-index` v1 rolling windows and paged archives |
| [`draft-namespaced-access-envelope-v0.md`](./draft-namespaced-access-envelope-v0.md) | Simulation only (`0x82` serialization) | Core `access-envelope` v1, grant bindings and head target selection |
| [`draft-namespaced-dag-node-v0.md`](./draft-namespaced-dag-node-v0.md) | Simulation only (`0x82` serialization) | Core `dag-node` v1 opaque leaves, ordered branches and required children |
| [`draft-collection-v0.md`](./draft-collection-v0.md) | Unstable / non-durable draft (`0x80..=0xFE`) | Stage 2 ADR 0013 `CollectionId`, `GenesisCidFormat`, policy verification, detached `PolicyEndorsement`, bare-CID `SignedHead` and soft freshness |
| [`draft-namespaced-policy-record-v0.md`](./draft-namespaced-policy-record-v0.md) | Simulation only (`0x82` serialization) | Core `policy-record` v1, authenticated schema pins and epoch transitions |
| [`draft-collection-conflict-v0.md`](./draft-collection-conflict-v0.md) | Unstable / non-durable draft (`0x80..=0xFE`) | Stage 2 ADR 0013 `EquivocationProof`, `ConcurrentHeadConflict`, `PolicyEquivocationProof`, `GovernanceForkConflict`, direct proof verifiers, and order-independent conflict classifiers |
| [`draft-shard-v0.md`](./draft-shard-v0.md) | Unstable / non-durable draft (`0x80..=0xFE`) | Stage 2 simulation host-layer `ShardDescriptor`, `ShardId`, domain-separated canonical paged Merkle manifest pages, traversal bounds, and fault attribution |
| [`draft-recovery-v0.md`](./draft-recovery-v0.md) | Unstable / non-durable draft (`0x80..=0xFE`) | External recovery records, manifest-ordered shard frames and systematic Reed-Solomon fragments |

## Durable registry

[Public object v1](./public-object-v1.md#profile-selection) assigns `0x01`
independently to CID version, SHA-256, envelope version, payload codec
version and namespaced serialization. Compression and encryption are
both `none` (`0x00`). The [durable core](./public-history-v1.md#exact-bytes)
uses UUIDv4 `3d0aa317-31d6-4593-8a6e-55780bbe254b` for `commit` v1 and
`history-index` v1. These core assignments do not select a filesystem.

[Public collection v1](./public-collection-v1.md#durable-assignments)
assigns `0x21` to the collection ID, `0x22` and `0x23` to the endorsement
and head kinds, `0x24` and `0x25` to their respective versions, and `0x26`
to Ed25519. `policy-record` v1 uses its own UUIDv4
`201f811e-3ef0-4b3c-a152-7ac473540c0c`. No assignment changes a CID,
commit, history page or peer operation.

Keep these versions and [vectors](../vectors/README.md) unchanged for
existing citations. Retired test identifiers `0xe1..=0xe6` and `0xf1..=0xf5`
and the test UUIDs are not aliases. [Qualify new versions separately](../../docs/adrs/0027-durable-public-object-profile.md#qualifying-a-candidate-without-reserving-identifiers).

### Public filesystem v1

**Effective only on human-approved merge of the [qualified change](../README.md#public-filesystem-v1-qualification-record)
after a final collision check.** Until then the [review table](../vectors/public-filesystem-v1/bindings.json)
reserves nothing. That merge registers UUIDv4 `7e16ab78-b862-400f-ba51-0c6fba685005`
for exactly `directory`, `directory-leaf`, `directory-index`, `inline-file`,
`flat-file`, `file-index` and `data`, each at version 1. It freezes the
[byte rules](./public-filesystem-v1.md) and [vectors](../vectors/public-filesystem-v1/README.md)
in the same change. No other versions or octets. Reject the retired
`cd141aa5-c3a7-45ef-9d85-7216e6390c5a` test namespace.

## Draft status

`draft-object-v0`, `draft-entity-v0`, `draft-namespaced-library-v0`,
`draft-file-v0`, `draft-file-cutoffs-v0`,
`draft-file-index-v0`, `draft-directory-v0`, `draft-ordered-directory-v0`,
`draft-prefix-directory-v0`,
`draft-namespaced-commit-v0`, `draft-namespaced-history-index-v0`,
`draft-namespaced-access-envelope-v0`, `draft-namespaced-dag-node-v0`,
`draft-collection-v0`, `draft-namespaced-policy-record-v0`, `draft-collection-conflict-v0`,
`draft-shard-v0`, and `draft-recovery-v0` are published for unstable Stage
1–2 simulation only, with one exception:
[ADR 0019](../../docs/adrs/0019-cli-sessions-and-hosting-consent.md)
permits `draft-object-v0`, including `draft-entity-v0` payloads, in the
disposable public CLI preview, in memory on same-machine loopback.
The library fixtures, experimental inline cutoffs, file indexes, ordered
and prefix directory pages, namespaced history, access envelopes, DAG
nodes and policies are not part of that preview.
Durable readers reject all draft identifiers.
