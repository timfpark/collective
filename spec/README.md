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

Directory skeleton initialized per
[ADR 0007](../docs/adrs/0007-workspace-layout-and-dependency-rules.md). No
format specifications or test vectors are published yet. A `verifiers/`
directory for independent second-language verifiers will be added alongside
the first published format specification.
