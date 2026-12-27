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

## Local directory import

On Linux and macOS the [importer](../../src/import.rs) passes relative
names and exact bytes to the [snapshot builder](../../../collective-fs/src/draft/snapshot.rs).
Include hidden entries and empty directories. Leave out the source
directory's own name, timestamps, permissions and other OS metadata.
The importer is not a command or permission to serve.

- Open the caller's directory without following links. Open children
  by one checked name relative to the parent handle, never by rebuilding
  an OS path. Reject special files, links and filesystem crossings.
- Enforce [draft limits](../../../../docs/adrs/0018-read-only-filesystem.md#limits-for-the-first-draft)
  during traversal. Allow up to 4,096 entries below the root and 16 MiB
  of file bytes before deduplication. The encoded objects together must
  also fit the 16 MiB preview store.
- Use a quiet source tree. A second bounded pass checks names, file
  identities and bytes. Any read error or detected change fails the
  entire import. This is not an atomic OS snapshot. The [import tests](../../src/import/tests.rs)
  compare the frozen batch with an in-memory tree.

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
  16 at once and two seconds each. Requests and ordinary replies have
  a 16 KiB limit. A successful listing has a separate bounded reply for
  up to 256 names, each with an optional directory marker and a newline.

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
  Both `join` and `ls` use the [filesystem reader](../../../collective-fs/src/draft/reader.rs)
  with local-first fetches by bare CID. Join lists only the root to suggest
  the first declared file. Listing checks the requested directories, not
  their children. Only a verified parent can establish an absent name.
- Commit the binding only after verification and, when attached, client
  confirmation. Check the receipt against the requested root and alias
  before printing it in the calling terminal. A standalone reader checks
  the independent share when reporting participation.
- The [prompt](../../src/session/prompt.rs) and shell use the same alias
  checks and owner dispatch. Both check the complete listing before
  printing names on stdout and the cache or loopback notice on stderr.
  A bounded input channel keeps blocking stdin off the runtime so `stop`
  and signals work at an idle prompt.
- [Process fixtures](../../src/session/tests.rs) inject private control
  directories and test handlers for pending commands. The
  [join and listing tests](../../src/session/tests/join.rs) record real HTTP
  requests at an independent loopback publisher. The installed command cannot serve.
