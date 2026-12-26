# Format specifications and test vectors

This directory holds language-neutral specifications and fixtures for
Collective's stored formats — the exact byte encodings stored inside immutable
editions. Keeping these artifacts outside `crates/` keeps stored editions
independent of Rust so independent implementations in any language can verify
and produce identical bytes
([ADR 0004](../docs/adrs/0004-implementation-language-and-stored-formats.md),
[ADR 0007](../docs/adrs/0007-workspace-layout-and-dependency-rules.md)).

## Layout

- [`formats/`](./formats/README.md) — published byte-level specifications and
  canonical identifier registries
  ([ADR 0009](../docs/adrs/0009-self-describing-cids-and-composable-codecs.md)).
- [`vectors/`](./vectors/README.md) — raw binary fixtures and structured hex
  **test vectors** (example inputs paired with exact expected bytes and content
  identifiers).

## Status

Unstable Stage 1–2 simulation draft formats
[`draft-object-v0`](./formats/draft-object-v0.md),
[`draft-commit-v0`](./formats/draft-commit-v0.md),
[`draft-collection-v0`](./formats/draft-collection-v0.md),
[`draft-collection-conflict-v0`](./formats/draft-collection-conflict-v0.md),
and [`draft-shard-v0`](./formats/draft-shard-v0.md) along with their
language-neutral test vectors
([`vectors/draft-object-v0/`](./vectors/draft-object-v0/README.md),
[`vectors/draft-commit-v0/`](./vectors/draft-commit-v0/README.md),
[`vectors/draft-collection-v0/`](./vectors/draft-collection-v0/README.md),
[`vectors/draft-collection-conflict-v0/`](./vectors/draft-collection-conflict-v0/README.md),
[`vectors/draft-shard-v0/`](./vectors/draft-shard-v0/README.md)) are published
for in-memory simulation and conformance testing. No **durable** stored-format
specifications are published yet; a `verifiers/` directory for independent
second-language verifiers will be added before any format freezes for durable
retention
([ADR 0004](../docs/adrs/0004-implementation-language-and-stored-formats.md),
[ADR 0009](../docs/adrs/0009-self-describing-cids-and-composable-codecs.md)).

## Shard experiment boundary

[Local partition experiments](../crates/collective-storage/docs/external/README.md#compare-local-partitions)
do not extend [draft-shard-v0](./formats/draft-shard-v0.md). Version `0x81`
still uses balanced splits, 32 entries per leaf, fanout 8 and a direct leaf
through 32 entries. Other layouts are out-of-band simulator inputs. The
implicit control counts two lists (entry roots, then stop boundaries), each
prefixed by its minimal unsigned LEB128 count and containing sorted, distinct
binary CIDs. It has no manifest, record ID or peer encoding.
