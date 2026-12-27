# Trying the experimental `collective` command

This build prints help and its version. On Linux and macOS you can also
run, check and stop a foreground host. **It cannot read or share files
yet.** No command installs a service, starts one automatically or contacts
peers.

**DRAFT PUBLIC** means the [planned preview](../../../../docs/adrs/0019-cli-sessions-and-hosting-consent.md)
is for disposable public data in memory only. Loopback limits connections
to this machine, not to your account. It offers no privacy, anonymity or
durable storage. Private and Tor-only inputs are unsupported.

## Prepare a local build

If you already have a trusted `collective` executable for your system, skip
this step. To build it yourself, run this from the repository root with
the [pinned Rust toolchain](../../../../rust-toolchain.toml):

```sh
cargo build --locked --release -p collective-cli --bin collective
```

Cargo may need to download dependencies. Add `--offline` if the registry
metadata and dependencies are cached.

## Install and inspect

Installation needs only the executable, not Cargo, root access, a remote
installer or a network connection. In a POSIX shell, copy it into a fresh
directory you own. Replace `target/release/collective` with the path to
your local build if it is elsewhere.

```sh
mkdir "$HOME/collective-preview" &&
  cp target/release/collective "$HOME/collective-preview/" &&
  "$HOME/collective-preview/collective" --help &&
  "$HOME/collective-preview/collective" --version
```

## Commands and exit codes

- `help`, `-h`, `--help`: show usage and preview limits.
- `version`, `-V`, `--version`: print the executable name and version.
- `host` (Linux and macOS): keep a host running in this terminal.
- `status` (Linux and macOS): check this account's sessions.
- `stop` (Linux and macOS): close this account's sessions.

These commands take no other arguments. Help, version, status and stop
write results to standard output. Normal completion exits `0`.
Invalid input and unavailable commands (including `serve` and `join`)
write only to standard error and exit `2`.
An unrecognized identifier version or hash in an otherwise valid link
requires a compatible build (exit `5`). If writing the result fails,
check the destination and retry (exit `1`).

## Try the foreground host

Run `collective host` in one terminal. It stays there and writes activity
only to standard error. It starts empty: **0 B donated**, no peer
listener, no announcements and no permission to serve. Only local commands
from your operating system account can control it.

In another terminal under the same account:

```sh
collective status
collective stop
collective status
```

`stop` waits for work to end and connections to close. If nothing is
running, `status` and `stop` both report `Stopped` without starting a host.
Ctrl-C in the owning terminal, termination (`SIGTERM`) or terminal loss
(`SIGHUP`) also ends the host (interruption exits `130`). Starting again
restores no data or permissions.

A second host reports a conflict (exit `1`). If control is unsafe, stale
or lost, expect `UNKNOWN: check the owning terminal` (exit `1`), **not**
confirmation that the host stopped. Check that terminal before retrying.
The command will not take over a stale socket or replay a request.

## Draft public links

This build checks link syntax for `join <link>` and `open <link> <path>`.
Even a valid link returns `Not available in draft preview`. No snapshot
is fetched or verified and no name is saved.

```text
collective://public/<cid>?draft=1&name=town&peer=127.0.0.1:49152
```

Copy the entire link, quoted in the shell. `<cid>` stands for the full
lowercase hexadecimal content identifier of the snapshot root. Only that
identifier selects the edition. `town` is a suggested local name, not a
path. Names start with an ASCII letter or digit and allow only those
characters, `-` and `_` (32 characters maximum). Device names such as
`CON` are invalid. A collision, even with `Town`, would suggest `town-2`,
then `town-3`, without replacing an existing name.

Use exactly one address: `127.0.0.1` or `[::1]` with a decimal port from
`1` to `65535` and no leading zeros. Keep the fields in the order shown,
without escapes, extra fields, credentials or fragments. Never put a key in a link.
Private, Tor-only and living collection links are unsupported.

## Remove

Stop the host first. Removing the executable does not stop a running
process. Then remove the executable and its empty installation directory:

```sh
rm "$HOME/collective-preview/collective"
rmdir "$HOME/collective-preview"
```
