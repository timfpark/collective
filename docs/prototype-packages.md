# Controlled prototype packages

**Hold both targets.** There is no approved download or trial. These are
the required builds, not support claims. A passing build, checksum or
signature alone is not permission to use a package in the lab.

| Native target and archive | Required account environment | Trusted signature | Real setup and upgrade smoke |
| --- | --- | --- | --- |
| `aarch64-apple-darwin`, Apple Silicon macOS 12+, ZIP | Local APFS with ownership, unlocked login, provisioned Data Protection Keychain app | Missing | Missing |
| `x86_64-unknown-linux-gnu`, Debian 12 (glibc 2.36), tar.gz | Local ext4 or Btrfs, owning desktop session, enrolled KeePassXC Secret Service | Missing | Missing |

Other systems and architectures are unverified. Obtain separate human
approval for signing, any transfer or publication, and each platform
check. Use isolated test logins and synthetic files only. Do not use
live accounts, production credentials in automation, or off-machine
peer connections. This does not replace [#388](https://github.com/timfpark/collective/issues/388)
or [#442](https://github.com/timfpark/collective/issues/442), or authorize
the [two-computer demonstration](./adrs/0032-collective-0-1-acceptance.md#who-can-authorize-a-run).

## Build one candidate per target

The release reviewer supplies `rev`, the **full 40-character lowercase
commit SHA** approved for both builds, independently of the checkout.
Use a clean native builder at that revision, the [pinned toolchain](../rust-toolchain.toml)
and [development prerequisites](../README.md#development), without
compiler or Cargo overrides. Compare `git rev-parse HEAD` with the pin.
Run `./tools/check`. Choose a new private output directory `out` outside
the checkout for each target. Run **only** that target's command.

On Mac, first follow [signing setup](../platform/macos/README.md).
Use an authorized Developer ID Application identity and matching profile.
Substitute the registered bundle ID, public certificate fingerprint and
profile path. Keep the team, bundle ID and sole `TEAM.BUNDLE.storage`
access group unchanged on upgrade. Never use a development group for
distribution. Supply `0.1.0` explicitly for the two numeric bundle fields;
the CLI and manifest keep the full Cargo version `0.1.0-preview.1`.

```sh
./tools/package-prototype build "$rev" aarch64-apple-darwin "$out" \
  0.1.0 org.example.collective '<certificate-sha1>' \
  /path/to/Collective.provisionprofile
```

On Debian 12, use the system GNU tar and gzip:

```sh
./tools/package-prototype build "$rev" x86_64-unknown-linux-gnu "$out"
```

The [packager](../tools/package-prototype) checks the pin and clean tree
before and after building, uses fresh Cargo output directories and
builds only `collective` with `--locked --release --target` for the named
target. Linux packs just the executable with normalized ownership, mode
and time. Mac sets `MACOSX_DEPLOYMENT_TARGET=12.0`, uses
[`tools/package-macos`](../tools/package-macos) and archives the **whole**
`Collective.app` with `ditto -c -k --keepParent`.

## Authenticate the delivery

Each directory contains one `collective-<Cargo version>-<target>` archive,
`SHA256SUMS` and `provenance.json`. Before signing, independently check
the archive layout and SHA-256 against **both** records, approved SHA,
tool versions, build recipe, provider and target. On Mac also check the
team, bundle, certificate, profile and entitlement scope. The entitlement
digest covers the rendered XML used to sign; the signed permissions must
match it exactly. The records are deterministic for the same inputs and
archive bytes, not a promise that timestamped signatures repeat.

Only an authorized human signs the **exact** manifest bytes with a
separate Ed25519 release key. For example, with OpenSSL 3 and an encrypted
key on the signing station, use its prompt, never a password argument:

```sh
openssl pkeyutl -sign -rawin -inkey /secure/release-key.pem \
  -in "$out/provenance.json" -out "$out/provenance.json.sig"
```

Keep the private key off the builder and out of the delivery. No signing
in CI. The manifest always requires the detached signature and says
`lab_usable: false`. Never edit it to claim success. Any changed bytes
require a new package, signature and evidence.

**Facilitator, before execution:** provision the reviewed verifier
(`tools/package-prototype`, `tools/package-macos` and the two
[Mac templates](../platform/macos/README.md#build-and-sign) in their
repository layout), a compatible Node.js runtime and trusted Ed25519
public key in PEM format independently of the four delivered files.
Confirm the public key fingerprint, `rev` and, for Mac, team and bundle
ID through the separate approval channel. Never accept a key or verifier
from the package. The reader needs neither a compiler nor a service.

Set `out` to the received directory and `key` to the trusted public key
file. In the approved test login, stage into a **new**, private directory
outside the store and working files. Choose one command:

```sh
./tools/package-prototype verify "$rev" aarch64-apple-darwin \
  "$out" "$key" "$HOME/collective-A" '<team-id>' org.example.collective
```

```sh
./tools/package-prototype verify "$rev" x86_64-unknown-linux-gnu \
  "$out" "$key" "$HOME/collective-A"
```

Verification checks the detached signature, pin, target, recipe, exact
filename and recomputed hashes before extracting the authenticated bytes.
On Mac it **also** checks the embedded profile, expiry, certificate,
Apple signature, team, identifier, versions and signed entitlements in
the extracted bundle. Respect Gatekeeper. Notarization and stapling need
separate approval. Never strip quarantine or extract the executable.
Stop on any error. Staging neither runs the client nor approves lab use.

## Reader handout

Use only the installation the facilitator verified for this check. Start
in a fresh shell. Set the command path for **your system only**:

```sh
# Mac
export PATH="$HOME/collective-A/Collective.app/Contents/MacOS:$PATH"
```

```sh
# Linux
export PATH="$HOME/collective-A:$PATH"
```

```sh
command -v collective
collective --version
collective --help
collective status
```

Check the installed path, `collective 0.1.0-preview.1`, `DRAFT PUBLIC`
and `Stopped`. No service starts. On Mac, use your unlocked login. On
Linux, [prepare the dedicated local KeePassXC vault](../crates/collective-storage-fs/docs/external/linux.md)
first. Use a password-protected, unsynchronized vault. Unlock only in
the provider. Never give Collective a password, key or vault filename.

Run `collective storage status`. **Only** if it says `Account store: not
initialized.` on a known new account, run:

```sh
collective storage init
```

On Linux enter the enrolled program path, direct collection path and
unlocked vault label. Check the session bus. Review the owner, paths,
limits and key-loss warning. Return declines; type `y` only to agree.
In KeePassXC choose **Allow**, not **Allow Once**. Save, close and reopen
the vault **from disk** before answering the second question. Expect
`Account store ready.` Run `collective storage status` again and require
`verified`. This prepares empty protected storage, not a backup. On any
access failure [recover access](../crates/collective-cli/docs/external/storage.md#owners-and-recovery);
do not reset or replace anything.

**Read separately, on this machine only.** The facilitator shares a
synthetic `blog` from another login with `collective share ./blog`,
reviews and confirms it, and keeps that terminal open. Anyone here
could copy it. Paste the entire `collective://public/` link between the
quotes. No contact import, second token or background host.

```sh
collective join '<public-link>'
```

Check `Joined blog`, the verified root from the link, no listener and
0 B donated. At `[/] reader>` enter one line at a time:

```text
ls
ls blog
ls blog/posts
open blog/posts/hello-world.html
leave blog
```

Expect `blog`, `posts/`, `hello-world.html`, then `Hello again` and a
newline. Check `VERIFIED` against the same root. The last leave returns
to the shell. End **all** your sessions and check for `Stopped`:

```sh
collective stop
collective status
```

The facilitator stops sharing separately with Ctrl-C. **No offline
retention:** preview names and bytes are temporary, in memory only, lost
on exit. Storage setup does not save them. Durable retention is pending
[#567](https://github.com/timfpark/collective/issues/567). Refresh and
retest this handout against the actual build after that work and before
[#569](https://github.com/timfpark/collective/issues/569).

## Required human evidence per target

Use a clean machine and login with no old store, item or enrollment.
Run the handout with the **actual** verified package. Record these
additional checks separately for each target:

1. Before accepting setup, decline with Return. Also try piped approval
   (`printf 'y\n' | collective storage init`). Require exit 1, empty
   stdout and no account, enrollment or key writes. Retry interactively.
2. After setup stop all processes. Reopen in a fresh login with the
   original Keychain or vault and `collective storage status`. Require
   verified access. `collective storage status --non-interactive` may
   succeed only with existing, prompt-free authorization. Do not weaken
   KeePassXC settings to pass.
3. Test an actual lock or denial of Data Protection access (screen lock
   alone is not evidence), or lock the enrolled vault and then quit
   KeePassXC. Require failed status, nonzero exit, empty stdout, safe
   guidance and no fallback, new key, reset or false absence. Restore
   access in the original login and verify again.
4. **Upgrade:** stop and check `Stopped`. Verify a distinct approved
   build into `collective-B`. Switch the shell path and check the binary
   and version. Run storage status, **not** setup. Require the same
   verified account, key generation, provider settings and untouched
   source bytes. For this build compare privately, after successful
   verification and stop, the SHA-256 of the first 36 bytes of the
   [store header](../crates/collective-storage-fs/src/objects/decision.rs)
   (`store/head`: format, store and generation) before and after.
   A selector alone proves nothing without verified reopen.
5. **Uninstall and reinstall:** stop and check status. Remove only the
   installed executable on Linux or whole app on Mac, and remove its
   path from the shell. Keep all [account files and settings](../crates/collective-cli/docs/external/storage.md#paths-and-space),
   keys, vault and originals. There is no startup item. Verify and stage
   the package again into a fresh directory. Repeat the identity and
   content checks without setup.

Record authorization, date, reviewer, OS/architecture, provider version,
both revisions and artifact hashes, signature checks, observed outputs
and exits, unchanged-identity result, cleanup, failures and verdict.
No raw logs, personal paths, identifiers or secrets. Any missing check
or mismatch means **hold**. The [unsigned fixtures](../tools/tests/package-prototype.test.js)
and [scripted reopen tests](../crates/collective-cli/src/session/storage/tests.rs)
in `./tools/check` are not human evidence or a power-loss test.
