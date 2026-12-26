# Following and publishing a living collection

A `CollectionId` names a collection across editions. Supply a
[`CollectionVerifier`](../../src/collection/mod.rs) for the separate
governance and publisher signatures. Assign local names explicitly with
`set_collection_petname`; peer suggestions never change them.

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
refresh policies and heads within the collection's peer scope.
[`publish_head`](../../src/collection/publish.rs) rechecks the signed
successor and ancestry, then flushes locally before calling the supplied
advertiser. Only matching external flush confirmations count, not delivery
or whole-edition coverage. The local API does not broadcast to known peers.
