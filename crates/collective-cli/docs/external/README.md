# Trying the experimental `collective` command

On Linux and macOS, you can read a **frozen public snapshot** on this
machine. Open one file from a link or join to browse. You can also share
a snapshot of an existing folder after you review and confirm it.
It's not a live folder. You can edit your original files as usual without
changing the snapshot.

You can't create a living collection or edit one in place. This preview
has no versioned commits, revision history, publishing or durable backup.
Separately, [`collective create`](./storage.md#register-this-folder)
registers a local working folder. It doesn't save an edition. `status`
reports sessions only.
The [storage commands](./storage.md) can prepare, check, back
up and restore a protected account store, rotate its key or retire it.
They never save a preview snapshot.
`share` doesn't apply working-folder exclusions or Git ignore rules.
There is no mount command. The [separate Linux trial](../../../collective-mount/docs/external/README.md)
cannot open a link or your own files and awaits human verification.
Its [benchmark](../../../collective-sim-cli/docs/external/mount-benchmark.md)
uses only a fixed synthetic plan, never a preview session.

The single-file install below is for the **preview**. For a controlled
package use the [reader handout](../../../../docs/prototype-packages.md#reader-handout)
only after verification. Keep the whole Mac app intact, including on
upgrade and removal. Neither target has lab approval.

**DRAFT PUBLIC** means the [preview](../../../../docs/adrs/0019-cli-sessions-and-hosting-consent.md)
keeps snapshots and the temporary reader cache in memory only. Reading
donates 0 B and shares nothing. No command starts a background service.
Connections stay on this machine (loopback). Anyone here could read your
share, but only your account controls it. There is no privacy or anonymity.
Private and Tor-only inputs are unsupported.

**For publishers already sharing `town`:** Edit `town/page-07.txt` in
your original folder. Open another terminal under the same account in
the folder containing `town`. Run `collective unshare town` to withdraw the
old share, then `collective share ./town`. Review the new snapshot and
type `y` to confirm. Send the new link. Old links do not follow changes.
Sharing again is not a commit and saves no earlier versions to restore.

## Four-step quickstart

The publisher and visitor use separate accounts on one Linux or macOS
machine. Start with no Collective sessions running.

**Publisher, before the visit:** Put `1890` followed by one newline in
`town/page-07.txt` and an unrelated public file in `town/archive/other.txt`.
Run `collective share ./town`. Review the path, files, size and audience,
then type `y` to share. Keep that terminal open. Send only the link
beginning with `collective://public/`, exactly as printed.

**Visitor, in one terminal:**

1. Install the trusted, ready-to-run `collective` executable by copying it
   into a folder you own. If you copy it into your home folder, use
   `~/collective` for `collective` below.
2. Copy the publisher's one public link.
3. Run `collective join '<link>'`, pasting the whole link between the
   quotes. Leave it running. Look for `Joined town`, `root verified`,
   `Standalone reader`, `Donated: 0 B` and `No listener. Sharing nothing.`
4. At that same `[/] reader>` prompt, enter the command after `Try:`. Here
   it's `open town/page-07.txt`. The verified directory supplies the name.

You should see `1890`. Only those four digits and the newline go to
standard output. Check that `Joined` and `VERIFIED` on standard error
both show the full root content identifier from the link. Joining fetched
only the root directory; opening fetched only the page, not `archive/`.
Afterward, type `leave town` or press Ctrl-D to close the reader.
Ctrl-C in the publisher's terminal ends sharing.

**What counts?** The four visitor actions assume one ready-to-run copy
and no installer prompts. Count any extra setup, confirmation or command
you need. With the files provided, the publisher takes three separate
actions: install, run `share`, confirm. You can
[check the count offline](../../../../scenarios/walkthrough/README.md)
without starting either session. The recorded walkthrough uses `serve`,
the original spelling of `share`.

**Trying both roles on one account?** You can read up to eight snapshots
and separately share up to four. A share called `town` can offer different
files than the reader called `town`. Leaving a reader doesn't withdraw
any share.
[Check ownership and stop each role separately](#check-participation-and-stop-just-what-you-intend).

**For contributors:** Reproduce the walkthrough from the repository root:

```sh
cargo test --locked -p collective-cli --test walkthrough
```

`./tools/check` runs it on every pull request. To record the six
[installed preview tasks](../../../../scenarios/walkthrough/README.md#run-the-installed-preview)
as advisory JSON, run the separate collector. The
[transcript counts](../internal/README.md#walkthrough-evidence) measure
actions and output, not human understanding or completion time.
[Stage 4](../../../../docs/adrs/0008-scorecard-for-evaluating-changes.md#8-ease-of-use)
remains inactive.

## Optional: try an outage after the first page

At `[/] reader>`, type `cd town`. At `[/town] reader>`, type `ls`,
then `ls archive`. Leave `other.txt` unopened. Type `status --verbose`:
the temporary cache uses
some of its 16 MiB limit, but you donated 0 B. There is no peer listener,
announcement or share. Listing a file did not download its contents.

Ask the publisher to press Ctrl-C in the `share` terminal. At the same
`[/town] reader>` prompt, compare these results:

| Command | What to expect |
| --- | --- |
| `open page-07.txt` | `1890` again, verified from the cache with no peer requests. |
| `open archive/other.txt` | Unavailable (exit `4`). `ls archive` still lists it. |
| `open archive/absent.txt` | No such name (exit `3`). The verified directory proves it was never in this snapshot. |

The cache is temporary, not a promise of offline access. If a peer sends
bytes that don't match the link or a required object, the reader discards
them and prints no file contents (exit `6`).

Type `leave town` to discard the cache and return to the shell. You can
now [remove the executable](#remove). The publisher's files stay in place.

## Prepare a local build

If you already have a trusted `collective` executable for your system, skip
this step. To build it yourself, run this from the repository root with
the [pinned Rust toolchain](../../../../rust-toolchain.toml):

```sh
cargo build --locked --release -p collective-cli --bin collective
```

Cargo may need to download dependencies. Add `--offline` if the registry
metadata and dependencies are cached.

## Optional: install and inspect a local build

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
- `create [--exclude <relative-path>]...` (Linux and macOS):
  [register this folder](./storage.md#register-this-folder) in a terminal.
- `storage init` (Linux and macOS): [review protected storage](./storage.md)
  in a terminal. No folder registration or file import.
- `storage status [--non-interactive]` (Linux and macOS): check access
  without initializing storage.
- `storage rotate` (Linux and macOS): confirm a local key change or
  [finish pending cleanup](./storage.md#change-the-storage-key).
- `storage retire` (Linux and macOS): [confirm permanent loss](./storage.md#retire-one-account-store)
  of the selected local store and its storage keys.
- `storage backup`, `storage restore` and `storage reconcile` (Linux and
  macOS): [back up or recover account storage](./storage.md#back-up-and-restore-offline)
  with the foreground host stopped.
- `join [--as <alias>] <public-link>` (Linux and macOS): verify the root
  directory and keep a temporary reader.
- `rename <old> <new>` (Linux and macOS): change a joined reader's local name.
- `ls` (Linux and macOS): list joined names without contacting peers.
- `ls <alias[/path]>` (Linux and macOS): list a directory in a joined snapshot.
- `open <public-link> <path>` (Linux and macOS): read once without joining.
- `open <alias>/<path>` (Linux and macOS): read from a joined snapshot.
- `leave <alias>` (Linux and macOS): close only the named reader.
- `share [--as <name>] <directory>` (Linux and macOS): review and confirm
  one snapshot. `serve` accepts the same options.
- `shares` (Linux and macOS): list active offers in name order.
- `link [--share] <name>` (Linux and macOS): copy one active offer's
  existing link. Use `--share` if a reader has the same name.
- `unshare [name]` (Linux and macOS): cancel one review or withdraw one
  share. `unserve` is an alias. Name the target when there's more than one.
- `status` (Linux and macOS): see who owns each session and what is shared.
- `stop` (Linux and macOS): close this account's sessions.
- `stop --recover-stale` (Linux and macOS): close all sessions and
  [clear confirmed-dead control sockets](#after-a-crash).

**More detail is optional.** Try `collective help --verbose`,
`collective status --verbose` or `collective open --verbose town/page-07.txt`.
Use `--verbose` once per command. At `reader>`, omit `collective`.
Starting `join --verbose` keeps the detail on at that prompt. A verbose
host doesn't change what other terminals print. The option never
confirms a share. To open a file named `--verbose`, use its joined path,
for example `open town/--verbose` at `[/] reader>`.

Shell help, version, listings, status, rename, leave, unshare and stop write
results to standard output. `share` and `link` write only one public link there,
and `open` writes only file bytes there. Prompts, reader help, join details
and all extra diagnostics go to standard error. `create` writes only to
standard error. Normal completion exits `0`.
Invalid input and unavailable commands exit `2`. If writing a result
fails (exit `1`), check the destination and `collective status` before
retrying.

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

A second host reports a conflict (exit `1`). Starting again restores no
readers, shares or permissions. Only `create` and storage commands ask
the host to open protected storage.

## Check participation and stop just what you intend

Run `collective status` in a shell or type `status` at `reader>`. An idle
foreground host is still running. Without a host, `join` and the first
`share` own separate sessions. `Stopped` means neither a host
nor a standalone session is running for this account. `status` also shows
an active storage owner without unlocking or verifying the store. Help
and status never contact peers.

`Serving: pending` means a separate `share` request is not yet active.
Joining cannot approve it. A **draining** share is closing its connections
and cannot accept new reads. For an active share, compare the root on the
`Joined` line with the one on the `Snapshot` line. Only the separately
confirmed snapshot is available to others, even if you joined a different
one under the same name.

`status` separates readers, sharing and resources. It lists active readers
in name order with their verified roots, not their peer addresses. It counts
joins and leaves in progress separately. `status --verbose` keeps the same
report and adds occupied slots, cache use, serving costs and active
listening addresses on standard error.
Each reader's count includes the objects it used that are still in
memory. These counts can overlap: if
two readers use the same object, the **shared 16 MiB cache** counts it
only once. A read can evict another reader's data, even its root. The
name still works, but the reader may need its peer again. The cache
excludes one-shot reads and the separately confirmed shares. This preview
keeps no offline copies, donates 0 B and makes no announcements.

| Action | What ends |
| --- | --- |
| `collective leave town` or `leave town` at `reader>` | Cancel that reader's reads. Discard its name, peer hint and any cached objects no other reader uses. The last leave ends standalone `join`, not a host or share. |
| `collective unshare town` from a shell | Close that offer's listener and connections. Readers, other shares and a foreground host stay open. Other people may keep copies. |
| Ctrl-C, termination (`SIGTERM`), terminal loss (`SIGHUP`) or owner exit | End just that standalone session, or all roles and key access if this is the foreground host. Interruption exits `130`. Closing a client tab does not stop a host. |
| `collective stop` | End this account's host or all its standalone sessions. Wait for work to end and connections to close. Already stopped is a successful no-op. |

`leave` and `unshare` report what remains running without contacting peers
or starting a host. A wrong name or repeated `leave` reports `Not joined`
(exit `1`) without changing anything. If local control is unsafe,
stale or lost, expect
`UNKNOWN: check the owning terminal` (exit `1`), **not** confirmation of
shutdown. Check that terminal and `status` before retrying. The command
will not take over a stale socket or replay a request.

Stopping requires no uninstall. It does not remove source files, redirected
output or copies held by others. Other accounts keep their sessions.

### After a crash

If a process dies abruptly, its local control socket can remain even
though the session is gone. Ordinary commands, including `stop`, leave
it alone. Run **`collective stop --recover-stale`** only when you want
to stop **all** of this account's sessions. There's no second prompt.

The command checks the host, reader, share and standalone storage owner.
It waits for reachable owners to shut down and removes only private
sockets it can prove are stale. If any check is uncertain, you still get
`UNKNOWN: check the owning terminal` (exit `1`), even if other sessions
stopped. Only an all-clear prints
`Stopped. No host, readers, shares or peer listener. No automatic start.`
(exit `0`). Repeating the command is safe. It doesn't restore sharing permission,
contact peers or change your files or editions.

Collective finds the control directory for you. On Linux it's
`/run/user/<euid>/collective` (`<euid>` is your effective user ID), or
`/tmp/collective-<euid>` only if the runtime directory is absent. On macOS
it's `collective` under the directory reported by
`/usr/bin/getconf DARWIN_USER_TEMP_DIR`. An unsafe directory is an error,
not a reason to try another location.

## Share a directory and withdraw it

Run `collective share ./town` from the directory containing `town`.
This captures the **actual folder**, not a saved edition. Neither
working-folder exclusions nor ignore files filter it. Check the full
path, link name, snapshot root, every entry **including hidden files**,
and the sizes in the calling terminal. If the folder name isn't a valid
link name, the suggestion is `snapshot`. Capture and review have five
minutes in all.

**Anyone on this machine could read the snapshot and keep copies.**
Direct loopback is not anonymous. Press Enter to decline, or type `y`
to confirm. Only then does the owner listen on `127.0.0.1` with a port
chosen by the operating system. Copy the single public link for `join`.

- **Without a host**, the **first** `share` terminal owns all offers.
  Add another from a second shell. Closing that second tab after
  confirmation doesn't stop sharing. Ctrl-C in the first terminal ends
  all shares but not a separate reader.
- **With a host**, confirm in the calling tab. The
  command returns to the shell. **Closing this tab will NOT stop sharing.**
  Keep the foreground host terminal open.

For example, run these commands under one account. Without a host, run
all but the first command in a second shell. Review and confirm **each**
folder separately:

```sh
collective share ./blog
collective share --as album ./photos
collective shares
collective link album
collective unshare album
```

`--as` chooses the name **visible in the public link**. Use 1 to 32 ASCII
letters, digits, hyphens or underscores. Start with a letter or digit
and avoid device names such as `CON`. Names differing only in ASCII case
conflict even during review or withdrawal. Choose another name; Collective
never replaces or renumbers a share.

`shares` lists only active offers, in byte order, with directory roots,
audience, owner and lifetime. `shares --verbose` adds costs and listening
addresses. `ls` lists only readers. If you also joined `album`, use
`collective link --share album`. A reader alone cannot supply a share
link. These lookups never ask peers, open another listener or extend
permission. Use the exact spelling shown.

To see the difference from another account, try
[withdrawing photos while the blog stays available](./independent-shares.md).
The exercise uses disposable accounts and different files under the same
reader and share names.

`unshare album` stops only that offer. It waits for its listener and
transfers to close. Anyone who fetched bytes can keep them, and bytes
already sent may still arrive. Other confirmed shares can still serve
their own copies. Use the name shown during review to cancel a pending
offer. With only one entry, `unshare` or `unserve` alone works. With
none, it reports nothing to withdraw. A missing target among several
entries, an unknown name or a request for an old or closing offer fails
without changing anything (exit `1`). The first share terminal stays
open until the last offer **and** any pending work end.

If printing the link fails, **check `collective status` before retrying**.
The owner can still be sharing. Edits never change a running share.
Confirm a new snapshot to include later edits. Sharing does not save or
publish an edition, announce holdings, donate space or promise a durable
copy.

Use a quiet directory of regular files and directories. The preview allows
up to 256 entries per directory and 4,096 in all. The files together
must fit in 16 MiB before deduplication. [Draft name and path limits](../../../../docs/adrs/0018-read-only-filesystem.md#limits-for-the-first-draft)
also apply. All four slots together have **16 MiB for distinct encoded
objects**, separate from the reader cache. Pending and closing offers
count toward the limit. Only one capture and review can run at a time.
Declining, a busy or full owner, an unsafe entry or a change detected
during capture leaves existing shares alone (exit `1`). Neither `share`
nor `serve` accepts a link, grant, bundle, `--edition` or `--publication`.
Each share allows four simultaneous connections and two reads through
delivery. Excess connections close rather than waiting for a slow reader.

## Join a draft public snapshot

Use the complete link from the publisher, quoted in the shell. This
example shows the shape of the command, not a live link:

```text
collective join 'collective://public/<cid>?draft=1&name=town&peer=127.0.0.1:49152'
```

`<cid>` stands for the full lowercase hexadecimal content identifier of
the snapshot root. `join` checks that the received bytes match it and
that the directory agrees with its list of children. That does not prove
the publisher's identity or that the files are available. Joining fetches
only the root. No files, subdirectories or peer addresses are saved to disk.

- **Without a host**, `join` starts at `[/] reader>`. Type `help` to see the
  [reader commands](#reader-commands) or go straight to the suggested file.
  To add another snapshot, type `join <link>` at that same prompt without
  shell quotes. A second shell can list, read, rename, check status and
  leave, but can't add a join to this prompt.
- **With a host**, `join` returns to your shell. The host keeps the
  reader until `collective leave town` or host exit. Closing the calling
  tab does not end it. Run `collective join '<link>'` again for each
  additional snapshot.

For a root that lists `page-07.txt`, look for `Try: open town/page-07.txt`
at `[/] reader>` or `Try: collective open town/page-07.txt` in the shell.
If the root lists no files, `List:` suggests listing it instead. No file
contents have been read yet. Joining never opens a peer listener,
serves cached bytes, donates space, announces holdings or changes a separate
share.

### Choose a local name

The name in a link is a suggestion, not proof of who sent it. If two
different snapshots suggest `blog`, you get `blog` and `blog-2`. To choose
the name yourself, run `collective join --as sam-blog '<link>'`. Already
joined? Run `collective rename blog sam-blog`, then
`collective open sam-blog/posts/hello-world.html`. Only the local reader
name changes, not the publisher's link, your folders or any share.
Renaming contacts no peer. Reads in progress finish on the original root.

Use the exact spelling shown by `collective ls`. Names start with an
ASCII letter or digit and allow only those characters, `-` and `_`
(32 characters maximum). Device names such as `CON` are invalid (exit `2`).
Automatic names use the first free suffix from `-2`, shortening the stem
to fit. An explicit name taken by another reader, even with different
capitalization, fails instead (exit `1`). Choose another name. You can
change the capitalization of your own reader; only the new spelling works.

`Already joined` means the same root is open. Once the name passes the
checks above, even `--as` or a different peer hint leaves the name, peer
and cache unchanged. Use `rename` to change the name. Leave and rejoin to
change peers.

### Reader limits and link checks

The account has eight slots, including joins and leaves in progress.
One join can verify its root at a time and two joined reads can run
together across all names. `Busy` means try again later. For
`Reader limit reached`, leave a snapshot first. Both exit `1` without
replacing another reader.

An idle reader still uses a slot even if its root leaves the cache.
The [trial of joining more snapshots](../../../collective-fs/docs/external/README.md#temporary-snapshot-membership)
is not an option in this preview.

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

## Reader commands

The brackets show where paths start. You begin at `[/] reader>` even
with just one snapshot. `/` is the list of joined names, not a directory
on your computer. Type one command per line without `collective`.
These examples use `town` as a snapshot's local name (alias).

| Command | Examples and results |
| --- | --- |
| `help` | Show commands and examples for this location. |
| `join [--as <alias>] <link>` | Paste another public link without quotes. `join --as sam-blog <link>` adds a reader without moving you. |
| `rename <old> <new>` | `rename blog sam-blog` changes the local name from anywhere in the prompt. |
| `ls [path]` | At `/`, `ls` lists joined names. `ls town` lists the snapshot's root directory. |
| `cd <directory>` | `cd town` moves to `[/town] reader>` only after verifying the directory. Now try `ls` or `cd archive`. |
| `cd /` | Return to the joined names without contacting peers. |
| `open <path>` | At `/`, use `open town/page-07.txt`. After `cd town`, use `open page-07.txt`. |
| `status` | See readers and what this account is sharing. `status --verbose` adds cache use and slot counts. |
| `leave [alias]` | `leave town` closes that reader from anywhere. Inside a snapshot, `leave` closes the current reader. At `/` the name is required. |

**Inside a snapshot, every path is relative to the displayed directory.**
At `[/town] reader>`, `open music/page-07.txt` looks only inside `town`,
even if you also joined `music`. For the other snapshot, use `cd /` first.
Neither `ls` nor `open` moves you. A failed `cd` leaves you where you were.
If another shell runs `collective rename town books` while you're in
`[/town/archive]`, the prompt changes to `[/books/archive]`. You're
still in the same directory, even if another reader takes the name `town`.

Leaving another reader keeps your location. Leaving the current reader
discards pending input and returns you to `/`, never to a remaining reader.
This works even if another shell closes the reader while the prompt is
idle. The last leave ends this prompt. Ctrl-D closes all its readers,
not a separate share.

A missing or extra argument shows how to use that command. An unknown
command points to `help`. Both show exit `2` and leave the prompt open.
Help and usage errors go to standard error without contacting peers or
changing the reader, cache or share.

## List a joined directory

In a shell, `collective ls` lists the joined names locally, one per line
in byte order. With no joins it succeeds with empty standard output and
a hint on standard error. For a directory or file, always include the
alias in the shell, regardless of the prompt location or session owner:

```text
$ collective ls
music
town
$ collective ls town
DRAFT PUBLIC | Local cache; 0 peer requests
archive/
page-07.txt
```

Standard output contains one name per line in byte order, including names
starting with a dot. A final `/` marks a directory; omit it when typing
the path. Match case exactly. Use single `/` separators, never `.` or `..`
components. Only `cd /` accepts a leading slash. Inside the snapshot,
the whole path including the current directory, but not the alias, must
fit 64 components and 4,096 bytes including separators. The
[draft name rules](../../../../docs/adrs/0018-read-only-filesystem.md#names-and-confinement)
also exclude spaces, escapes and control characters.

For a directory, `ls` checks the path, asking the peer only for metadata
missing from memory. It never opens the listed children. A name
does not guarantee the file is available. The source notice and confirmation
of an empty directory go to standard error. A verified empty directory
prints no names and succeeds.

An unknown or inactive alias in the shell reports `Not joined` (exit `1`).
Invalid paths fail before lookup (`2`). A verified directory can show that
a name is absent or a file was used as a directory (`3`, distinct messages).
Unavailable metadata (`4`) proves neither. Unsupported formats, corrupt
bytes and invalid directories use the same codes as `join` (`5` to `7`).
A failed lookup or verification prints no names.

## Open a verified file

If you know the path, use the quoted link directly. Replace `<public-link>`
with the full link shown by the publisher. The same link and privacy rules
apply as for `join`.

```text
collective open '<public-link>' history/page-07.txt > copy.txt
```

This reads from the linked root, not a local name. It runs in the calling
process or through an existing foreground host. Its temporary cache and
connection are discarded even on failure or interruption. Any joined
reader stays separate.

If you already joined `town`, type `open town/history/page-07.txt`
at `[/] reader>`. From another shell under the same account, use the
full name:

```sh
collective open town/history/page-07.txt > copy.txt
```

Use the exact case and separate names with `/`. Paths are relative to
the snapshot. Absolute paths, `..`, empty components and directory targets
are invalid. See the [draft name and path limits](../../../../docs/adrs/0018-read-only-filesystem.md#names-and-confinement).
Only missing objects along this path and the file's data are requested.
If all are still cached, the read works after the publisher stops.

`open` checks the directories, file and all its data before writing any
bytes. Standard output is the exact file, including binary data or an empty
file, with no added newline. Standard error reports the verified path,
full root, byte count and loopback or cache use. `--verbose` adds the
checks performed. `VERIFIED` means the bytes match that root, not that
the publisher is trusted, the edition is current or a durable copy exists.

| Exit | What to check |
| --- | --- |
| `1` | `Not joined`: join first or supply the link. For an output error, discard any partial copy and check the destination. |
| `2` | Check the link, path and that the target is a file. |
| `3` | A verified directory has no such name, or a path component names a file instead of a directory. Check spelling and case. |
| `4` | Required data is unavailable. Ask the publisher to share the same snapshot again. |
| `5` | A compatible reader is required. |
| `6` | Bytes did not match their identifier and were discarded. |
| `7` | Intact objects are malformed or inconsistent. Ask for a corrected snapshot. |
| `130` | Interrupted. Interrupting a client does not stop its host. |

At `reader>` a failed action shows its exit code and the prompt stays open.
Read and verification failures write no file bytes. Check the exit status
before using a redirected copy.

## Remove

Run `collective stop` to end all sessions for your account, then check
`collective status` for `Stopped`. Repeating `stop` is safe. Removing the
executable alone does not stop a running process.

Delete just the copy you installed (`~/collective` if you used your home
folder). Keep any protected store, enrollment and key. Uninstalling does
not retire them. There is no startup item to disable. Empty temporary
directories used for local coordination may remain. If you used the
separate preview directory above, remove it once empty:

```sh
rm "$HOME/collective-preview/collective"
rmdir "$HOME/collective-preview"
```
