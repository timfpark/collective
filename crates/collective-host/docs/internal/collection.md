# Living collection state and publication

Keep [public v1 evidence](./peer.md#public-release-dispatch) separate
from these draft policy, head and conflict records.

The [write permit](./host.md) serializes each local decision through flush
or rollback. Never use a caller's snapshot as the rollback floor.

- [`policy.rs`](../../src/collection/policy.rs) pins the accepted policy
  tip. Its visible links retain the original bytes back to genesis.
  `collection.policies` stores the anchor, operator pin and CID-keyed
  certificates. Follow verified predecessor links, then recheck the chain
  from genesis. A displaced branch can still authenticate an offline edition.
- [`head.rs`](../../src/collection/head.rs) separates the latest verified
  floor from the readable pointer in `collection.heads`. Neither reading
  nor auditing a historical body changes the floor.
- [`publish.rs`](../../src/collection/publish.rs) consumes the matching
  [pending tip](./commit.md) in the same transaction as both head rows.
  Keep history walks local while holding the permit. Release it before
  advertising. Never put reader keys into metadata or send them to peers.

## Conflict evidence and review

- [`conflict/`](../../src/collection/conflict/mod.rs) reclassifies signed
  candidates in `collection.equivocations` on reload, deriving quarantines
  from all overlapping signers. Merge evidence even during a freeze. A
  [governance fork](../../src/collection/conflict/governance.rs) blocks both
  tiers until explicit branch selection. Direct proofs can arrive before
  either competing successor or after a higher position. [Publisher
  equivocation](../../src/collection/conflict/publisher.rs) freezes its epoch.
- Store the first superseding signed body in `collection.heads` in the same
  flush as the new floor. Retain every original body and signature separately
  from any smaller proof selected for exchange.
- [Target resolution](../../src/collection/conflict/inputs.rs) uses the
  [verified object reader](../../../collective-object/src/commit/format.rs)
  for preparation, audit and predecessor checks. Select by serialization
  and exact identity before consulting any grants. Keep the binding
  verifiable even if the old commit key has been retired.
- [Resolution](../../src/collection/conflict/resolution.rs) checks authenticated
  roster changes and reuses the [enrollment guard](./commit.md).
  Merge maximal tips in bounded layers.
  Withhold old capabilities on revocation, but link new private stages with
  keys inside the encrypted payload. Pin stages separately from the final tip.
- [Audit](../../src/collection/audit/mod.rs) checks bounded stage paths,
  enrollment and revocation evidence, timestamps and complete archival page
  chains locally. Acknowledgment compares the exact reverified evidence
  under the write permit. Never discard an equivocation proof on acknowledgment.

See [ADR 0013](../../../../docs/adrs/0013-commit-history-edition-chaining-and-mutable-heads.md)
for the distinction between commit ancestry and visible links.
