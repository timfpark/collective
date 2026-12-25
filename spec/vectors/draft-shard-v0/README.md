# `draft-shard-v0` test vectors

> **Status: Unstable / Non-durable draft fixtures.**
> These fixtures lock the exact byte layout, canonical Merkle manifest tree
> rules, traversal caps, and fault attribution of
> [`spec/formats/draft-shard-v0.md`](../../formats/draft-shard-v0.md) for
> Stage 2 simulation conformance testing. They do not represent a frozen
> durable stored format
> ([ADR 0004](../../../docs/adrs/0004-implementation-language-and-stored-formats.md),
> [ADR 0009](../../../docs/adrs/0009-self-describing-cids-and-composable-codecs.md),
> [ADR 0014](../../../docs/adrs/0014-shards-as-unit-of-replication.md)).

## Layout

- `manifest.json` — structured language-neutral metadata pairing every binary
  fixture with its lowercase hexadecimal bytes, logical fields, expected
  `ShardId` / page CIDs, optional tightened `ShardBounds`, and expected
  error/fault attribution (`Peer`, `PolicyGap`, or `Publisher`).
- `valid/` — valid single-leaf and multi-page shards (including the ADR 0014
  walkthrough shards `S1` and `S2`, a multi-root single-leaf shard, a depth-1
  33-object multi-page multi-root shard, and a shard with self-delimiting
  foreign-hash `stop_boundaries` and non-entry object CIDs).
- `boundary/` — exact-limit fixtures (minimum 1-object 1-byte shard, exact
  single-leaf upper boundary at `32` objects including a `4 MiB` entry, and
  exact depth-2 threshold at `257` objects across 12 canonical pages).
- `malformed/` — negative fixtures covering peer integrity and pre-hash size
  failures, `FormatPolicy::DurableOnly` draft rejections, unfamiliar version
  and hash-algorithm policy gaps, domain-separation mismatches against edition
  `ObjectEnvelope` bytes, wrapped single-leaf trees (both unary and split),
  noncanonical fanout/split/shape/tree-level violations, excessive depth, page,
  and metadata-byte bounds enforced before child traversal, unsorted/duplicate
  CID lists, `entry_roots`/`stop_boundaries` and manifest boundary overlap,
  missing entry roots, subtotal and object byte-length mismatches, and checked
  `u64` arithmetic overflow on both object counts and byte sums.
