# collective-cli

- **Kind:** `binary`
- **Runtime:** `io`
- **Workspace dependencies:** [`collective-object`](../collective-object/README.md),
  [`collective-fs`](../collective-fs/README.md); on Linux and macOS,
  [`collective-host`](../collective-host/README.md),
  [`collective-http`](../collective-http/README.md),
  [`collective-runtime`](../collective-runtime/README.md),
  [`collective-storage`](../collective-storage/README.md),
  [`collective-storage-fs`](../collective-storage-fs/README.md),
  [`collective-tokio`](../collective-tokio/README.md),
  [`collective-transport`](../collective-transport/README.md) and
  [`collective-working-folder`](../collective-working-folder/README.md);
  optional [`collective-mount`](../collective-mount/README.md)

`collective-cli` builds the single user-facing `collective` executable.
It handles help, version and draft public snapshot links. On Linux and
macOS it lists verified directories without fetching file contents,
verifies files over loopback HTTP — once from a link or using a joined
reader at a prompt or in an explicit foreground host — and can `share`
up to four [independently confirmed snapshots](../../docs/adrs/0039-independent-snapshot-shares.md).
`shares` lists the offers, `link --share` repeats one link and `unshare`
withdraws one offer. Up to eight outbound-only readers share a 16 MiB
cache, separate from the 16 MiB serving store. `status` reports both
roles. `leave` closes only a reader. `serve` and `unserve` are
[compatible spellings](../../docs/adrs/0035-collection-cli.md#stop-just-one-thing).
Private local control coordinates sessions per
[ADR 0019](../../docs/adrs/0019-cli-sessions-and-hosting-consent.md) and
[ADR 0028](../../docs/adrs/0028-browsing-joined-collections.md).

[Protected storage](./docs/external/storage.md) is separate. `create`
[registers the caller's folder](./docs/external/storage.md#register-this-folder)
and fixed exclusions without saving files. First use asks separately
about preparing storage. `storage init` offers just that setup.
`storage status` checks access. `storage rotate` changes the local key
or finishes cleanup.
`storage retire` separately confirms permanent loss. With the foreground
host stopped, `storage backup` exports an encrypted snapshot, `storage
restore` verifies it in a new store, and `storage reconcile` checks the
original history and folder identities before allowing writes. These
commands never use the peer network. The foreground host opens storage
only on demand ([ADR 0041](../../docs/adrs/0041-protected-storage-setup.md)).

The internal [working-folder save](./docs/internal/README.md#saving-and-recovering)
compares a whole folder with a verified local edition. The account owner
rechecks the approved public v1 snapshot and saves it with its history
in one protected transaction. No command saves an edition yet.
The internal [publisher review](./docs/internal/README.md#publisher-identity)
uses the protected account owner to verify signing authority and recover
a lost publisher. It adds no `publish` command or permission to share.

The `mount-trial` feature wires only a
[non-shipping example](../collective-mount/docs/external/README.md).
It does not add a command or attach to preview readers.
The separate `membership-trial` feature is for the
[machine benchmark](../collective-sim-cli/docs/external/membership-benchmark.md)
only, and `share-trial` enables isolated owner counters for the
[independent-share benchmark](../collective-sim-cli/docs/external/share-experiment.md).
None of these features is part of the default build; do not distribute
trial builds.

- [Local installation, removal and commands](./docs/external/README.md)
- [Entrypoint and implementation invariants](./docs/internal/README.md)
