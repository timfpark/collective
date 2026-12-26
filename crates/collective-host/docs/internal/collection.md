# Living collection state and publication

The [write permit](./host.md) serializes each local decision through flush
or rollback. Never use a caller's snapshot as the rollback floor.

- [`policy.rs`](../../src/collection/policy.rs) pins the accepted policy
  tip. Its visible links retain the original bytes back to genesis.
  `collection.policies` pairs the sequence and CID with detached certificates.
  Verify the complete incoming chain before comparing branches; merge signer
  evidence on matching ancestors even when rejecting a shorter chain.
- [`head.rs`](../../src/collection/head.rs) stores two signed bodies in
  `collection.heads`. The latest body supplies the position. Recheck historical
  bodies under their own epochs. Keep rival evidence in
  `collection.equivocations`; a governance fork blocks all advancement,
  publisher equivocation only the affected epoch.
- [`publish.rs`](../../src/collection/publish.rs) consumes the matching
  [pending tip](./commit.md) in the same transaction as both head rows.
  Keep history walks local while holding the permit. Release it before
  advertising. Never put reader keys into metadata or send them to peers.

See [ADR 0013](../../../../docs/adrs/0013-commit-history-edition-chaining-and-mutable-heads.md)
for the distinction between commit ancestry and visible links.
