# Trying the experimental `collective` command

On Linux and macOS you can share one directory snapshot or join a snapshot
on this machine. Run either command on its own or keep both sessions in a
foreground host. **This build cannot open files or list folders yet.**
No command installs or starts a background service.

**DRAFT PUBLIC** means the [preview](../../../../docs/adrs/0019-cli-sessions-and-hosting-consent.md)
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
- `join <public-link>` (Linux and macOS): verify the root directory and
  keep one temporary reader.
- `serve <directory>` (Linux and macOS): review one snapshot and decide
  whether to share it.
- `unserve` (Linux and macOS): withdraw the share, not the reader or host.
- `status` (Linux and macOS): check this account's sessions.
- `stop` (Linux and macOS): close this account's sessions.

Help, version, status, unserve and stop write results to standard output.
`serve` writes only the public link there. Prompts, join details and
diagnostics go to standard error. Normal completion exits `0`. Invalid
arguments and unavailable commands exit `2`. If writing a result fails
(exit `1`), check the destination and `collective status` before retrying.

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

## Share a directory and withdraw it

Run `collective serve ./town` from the directory containing `town`. Check
the full path, every name **including hidden files**, and the size in the
calling terminal. **Anyone on this machine could read the snapshot.**
Direct loopback is not anonymous. Press Enter to decline, or type `y`
to confirm. Only then does the owner listen on `127.0.0.1` with a port
chosen by the operating system. Copy the single public link for `join`.
If the directory name is not a valid link name, the suggestion is `snapshot`.

- **Without a host**, keep the `serve` terminal open. Ctrl-C there ends
  the share. A separate reader stays open.
- **With a host**, confirm in the calling tab within five minutes. The
  command returns to the shell. **Closing this tab will NOT stop sharing.**
  Keep the foreground host terminal open.

Run `collective unserve` from another shell of the same account to close
the peer listener and its connections and discard the snapshot. A running
host and any reader stay open. This cannot remove copies already fetched.
Edits never change a running share. Withdraw it and confirm a new snapshot
to share changes. Serving does not publish an edition, announce holdings,
donate space or promise a durable copy.

Use a quiet directory of regular files and directories. The preview allows
up to 256 entries per directory and 4,096 in all. The files together
must fit in 16 MiB before deduplication. The encoded snapshot must also
fit in 16 MiB. [Draft name and path limits](../../../../docs/adrs/0018-read-only-filesystem.md#limits-for-the-first-draft)
also apply. Declining, an unreadable entry, a symbolic link, a detected
change during import or a limit violation leaves nothing shared (exit `1`).
A second `serve` fails without replacing the first share.

## Join a draft public snapshot

Use the complete link from the publisher, quoted in the shell. This
example shows the shape of the command, not a live link:

```text
collective join 'collective://public/<cid>?draft=1&name=town&peer=127.0.0.1:49152'
```

`<cid>` stands for the full lowercase hexadecimal content identifier of
the snapshot root. `join` checks that the received bytes match it and
that the directory agrees with its list of children. That does not prove
the publisher's identity or that the files are available. Only the root
is fetched. No files, subdirectories or peer addresses are saved to disk.

- **Without a host**, `join` stays at `reader>`. Type `status` to check
  participation. A failed command shows its exit code and leaves the
  prompt open. Type `leave town` or end input to close the reader.
- **With a host**, `join` returns to your shell. The host keeps the
  reader until stopped. Closing the calling tab does not end it.

For a root that lists `page-07.txt`, look for `Try: open town/page-07.txt`
at the prompt or `Try: collective open town/page-07.txt` in the shell.
These are path suggestions for the upcoming `open` command. No file
contents have been read. Joining never opens a peer listener, serves
cached bytes, donates space or changes a separate share.

`town` is a temporary local name, not a path. Names start with an ASCII
letter or digit and allow only those characters, `-` and `_` (32 characters
maximum). Device names such as `CON` are invalid. A second join, even
with a different name, fails without replacing the reader (exit `1`).

Use exactly one address: `127.0.0.1` or `[::1]` with a decimal port from
`1` to `65535` and no leading zeros. Keep the fields in the order shown,
without escapes, extra fields, credentials or fragments. Never put a key in a link.
Private, Tor-only and living collection links are unsupported. `--tor-only`
or the presence of `COLLECTIVE_TOR_ONLY` in the client or host environment
blocks direct access. There is no fallback.

An unavailable peer or root exits `4`. An unsupported identifier, hash
or object format requires a compatible build (exit `5`). Mismatched
bytes are discarded (exit `6`). Intact bytes that do not describe a
valid public directory, including mismatched child links, exit `7`.
None of these failures establishes a reader.

## Remove

Stop any sessions first. Removing the executable does not stop a running
process. Then remove the executable and its empty installation directory:

```sh
rm "$HOME/collective-preview/collective"
rmdir "$HOME/collective-preview"
```
