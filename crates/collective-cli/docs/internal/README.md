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
cover aliases and input boundaries. One-shot `open` still checks syntax
only. Reject Tor-only policy in either process before direct access.

The [process tests](../../tests/cli.rs) exercise the executable and check
exit codes and the two output streams separately. Follow
[ADR 0019](../../../../docs/adrs/0019-cli-sessions-and-hosting-consent.md)
when adding commands.

## Account-only control

On Linux and macOS, [local control](../../src/control.rs) uses filesystem
Unix sockets, never TCP or the [HTTP peer protocol](../../../collective-http/README.md).
Other platforms have no control channel or network fallback.

- The [registry](../../src/session/registry.rs) locks one directory per
  effective user while choosing an owner. Bind a standalone role only on
  confirmed host absence. Connect to an existing host under the lock and
  keep that stream; never look up a replacement or replay a command.
- [Endpoints](../../src/control/endpoint.rs) require checked ancestors,
  private `0700` directories, `0600` sockets and matching user IDs on
  both ends. Owners lock their subdirectories through cleanup. Session
  commands never enable stale socket recovery. Empty lock directories
  can remain; they contain no session records.
- Control requests require a complete frame and end of input. A staged
  request keeps the client connected during preparation. Commit only
  after its final confirmation. Exchanges run concurrently, bounded to
  16 at once, two seconds each and 16 KiB per body.

## Session lifetime

The [session runner](../../src/session.rs) starts the foreground host
without transport backends or replication. Each role gets its own task
group and 16 MiB in-memory store. Reserve the role before preparation;
a disconnect drops just the provisional work. Log only activity and
counts in the host terminal. On stop, cancel work and close the control
socket **before** replying. The client requires both acknowledgement
and endpoint release.

## Joining and dispatch

- The [reader](../../src/session/reader.rs) checks the link again in the
  owner. Only this role gets a direct, outbound-only loopback HTTP client,
  with one peer, no retries and a deadline shorter than the control exchange.
  Fetch by bare CID, then check the public directory schema and links with
  `collective-fs`. Suggest the first declared file without following a child.
- Commit the binding only after verification and, when attached, client
  confirmation. Check the receipt against the requested root and alias
  before printing it in the calling terminal. A standalone reader checks
  the independent share when reporting participation.
- The [prompt](../../src/session/prompt.rs) and shell use the same alias
  checks and owner dispatch. A bounded input channel keeps blocking stdin
  off the runtime so `stop` and signals work at an idle prompt.
- [Process fixtures](../../src/session/tests.rs) inject private control
  directories and test handlers for pending commands. The
  [join tests](../../src/session/tests/join.rs) record real HTTP requests
  at an independent loopback publisher. The installed command cannot serve.
