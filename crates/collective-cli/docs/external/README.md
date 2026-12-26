# Trying the experimental `collective` command

This build prints help and its version. It cannot read or share files.
It needs no account, settings, database or running host. It creates no
session, starts no service, opens no listener and contacts no peers.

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

The command uses only the Rust standard library, but Cargo may need registry
metadata for other workspace members. Add `--offline` if it is cached.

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

Use one command with no other arguments. Success writes to standard output
and exits `0`. Invalid input and unavailable commands (including `host`,
`serve` and `join`) write only to standard error and exit `2`. If writing
the result fails, check the destination and retry (exit `1`).

## Remove

Remove just the executable and its empty directory:

```sh
rm "$HOME/collective-preview/collective"
rmdir "$HOME/collective-preview"
```
