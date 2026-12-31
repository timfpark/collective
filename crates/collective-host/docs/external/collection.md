# Following and publishing a living collection

For the frozen public profile, use [public release reads](./peer.md#public-release-reads).
The local publication APIs below use the separate draft record layouts.

A `CollectionId` names a collection across editions. Supply a
[`CollectionVerifier`](../../src/collection/mod.rs) for the separate
governance and publisher signatures. Assign local names explicitly with
`set_collection_petname`; peer suggestions never change them.

[Namespaced policies](../../../../spec/formats/draft-namespaced-policy-record-v0.md)
pin the next record's format and complete schema. An unsupported pin
stops verification before the next certificate or competing record;
it does not invalidate the current epoch.

1. [Accept a policy chain](../../src/collection/policy.rs) from genesis.
   `collection_state` restores and rechecks it after a restart.
2. [Accept a signed head](../../src/collection/head.rs). This immediately
   raises the rollback floor, even if the target is unavailable. Read from
   `active_readable_head`, not `latest_verified_head`.
3. Once the commit and data root are local, call `promote_readable_head`.
   For a wrapped commit, also supply its access envelope and a reader grant
   resolver. Failed validation leaves the prior edition readable. Use
   `head_freshness` for the optional `STALE HEAD WARNING`, never to deny access.

[Save commits](./commit.md) offline under a pending tip key. Before signing,
refresh policies and heads [within the collection's peer scope](./peer.md#living-collections).
[`publish_head`](../../src/collection/publish.rs) rechecks the signed
successor and ancestry, then flushes locally before calling the supplied
advertiser. Only matching external flush confirmations count, not delivery
or whole-edition coverage. The local API does not broadcast to known peers.

## Resolving competing heads

`HeadRejection::Conflict` means the host retained the evidence. Check
`collection_state` rather than picking a winner. The last readable edition
remains available offline.

A candidate targets a [public commit](./commit.md) or an
[access envelope](./host.md#save-or-publish). An unsupported schema
stops preparation; it is not a missing grant or a public commit.

- **A publisher signed different bodies at the same position.** The host
  quarantines the overlapping keys and freezes that epoch. Recover with an
  endorsed next policy that removes those keys and starts at `min_head_seq = 1`.
- **Stewards endorsed competing policies.** Both policy and head advancement
  stop, even for longer chains. After independent confirmation, a local
  operator can [pin a candidate](../../src/collection/conflict/governance.rs)
  with `trust_policy` at the first divergence. This permanently rejects rival
  prefixes. Otherwise migrate to a new collection ID.
- **Different publisher groups signed different bodies.** Use
  [`prepare_head_resolution`](../../src/collection/conflict/resolution.rs)
  offline. One target needs only metadata reconciliation. For different
  envelopes supply `ConflictAccess`, the intended membership and matching
  grants. For different commits supply the application-merged data root.
  Make the returned staging commits available alongside the final target.
  Sign the proposed head and call `publish_head_resolution` once.

## Reviewing a supersession

Use [`audit_conflict_resolution`](../../src/collection/audit/mod.rs) on
each `superseded` record, or `promote_readable_head_with_audits` to receive
the reviews with a readable edition. Display every `CONFLICT RESOLUTION
WARNING`. A missing local object or lack of roster visibility is not proof
of reconciliation. The simpler `promote_readable_head` surfaces warnings
without moving the readable pointer. Only `acknowledge_conflict_audit`
releases the reviewed set; a new signature requires a fresh review.
