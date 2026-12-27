# Inside `collective-cli`

The [entrypoint](../../src/main.rs) handles help and version before any
session setup. Keep these paths independent of storage, networking, host
discovery and the simulator. Reject unexpected arguments before writing
any result. Never echo rejected input, even in diagnostics.

The [public link codec](../../src/link.rs) shares one checked constructor
between publishers and readers. Use `PublicLink` for both; never let a
URL library normalize the input or resolve a hostname. The parser checks
the draft CID format, not the object's contents. Verify the root bytes
before binding a local alias. The [codec tests](../../src/link/tests.rs)
cover aliases and input boundaries. Link validation in `join` and
one-shot `open` is diagnostic only.

The [process tests](../../tests/cli.rs) exercise the executable and check
exit codes and the two output streams separately. Follow
[ADR 0019](../../../../docs/adrs/0019-cli-sessions-and-hosting-consent.md)
when adding commands.

## Account-only control

On Linux and macOS, [local control](../../src/control.rs) uses a filesystem
Unix socket, never TCP or the [HTTP peer protocol](../../../collective-http/README.md).
Other platforms have no control channel or network fallback. No command
uses it yet.

- Supply an existing, dedicated `0700` directory on a local filesystem.
  The [endpoint checks](../../src/control/endpoint.rs) require an absolute
  path without symlinks, a `0600` socket and the same effective user on
  both ends. Only `Server::bind` can reclaim a stale socket, under an
  exclusive directory lock after connection refusal and an identity check.
- Call `request` once per operation. Distinguish a rejection from lost
  contact: an I/O failure does not mean the owner stopped. Never replay
  the operation standalone.
- Pass a handler and a shutdown signal to `Server::serve`. Validate the
  operation and body before changing state. Keep the handler cancellable:
  each exchange has a two-second deadline and each body is limited to
  16 KiB. The [test handler](../../src/control/tests.rs) shows how separate
  connections share state without exposing a command.
