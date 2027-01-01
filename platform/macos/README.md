# macOS Data Protection Keychain

[MacKeychain](../../crates/collective-storage-fs/src/keychain/mod.rs)
keeps each local store generation's key in the owning user's login session,
on this Mac only. It never uses the older file keychain. The
[storage commands](../../crates/collective-cli/docs/external/storage.md)
require the signed app. Signing alone does not initialize a store.
The public preview still runs in memory.

The internal [publisher workflow](../../crates/collective-cli/docs/internal/README.md#publisher-identity)
uses the same private group, not a new entitlement. The original
`Collective` service contains only storage generations. Each daily
signing item uses an independent random service identifier and the
`Collective` account label. Neither the publisher nor the governor role
is a lookup attribute. The offline governor's secret stays off this Mac.

For the [controlled Apple Silicon prototype](../../docs/prototype-packages.md),
use the pinned build and verification commands there, not a bare binary.
They wrap the signing steps below, preserve `Collective.app` in a ZIP
and check the profile and signed permissions again after extraction.
Neither code signing nor a version check proves access to a stored key.

## Prepare a signing identity

Use macOS 12 or later, current Xcode command line tools (including Swift),
Node.js and the [repository toolchain](../../README.md#development).
Ordinary tests need no certificate or Keychain items. To use the provider,
Apple requires the main executable to run inside a signed bundle with a
[provisioning profile](https://developer.apple.com/documentation/technotes/tn3125-inside-code-signing-provisioning-profiles)
authorizing its entitlements (signed permissions).

1. Register an explicit Mac App ID with your Apple Developer team. Use
   the team ID as the App ID prefix. Enable Keychain Sharing and reserve
   `TEAM_ID.BUNDLE_ID.storage` for **this app alone**. Keep the team,
   bundle ID and group stable across upgrades. Use a different bundle ID
   for development; never grant a test build access to release items.
2. For development, install an Apple Development identity in your login
   keychain and issue a Mac development profile for that certificate,
   App ID and Mac. For distribution, use a Developer ID Application
   identity and corresponding Developer ID profile. The profile may
   authorize `TEAM_ID.*`; the app claims only the exact private group.
3. Keep the downloaded `.provisionprofile` outside the repository. Find
   the certificate's **public** SHA-1 fingerprint in Keychain Access.
   Use the 40 hexadecimal digits without separators. Never export the
   private key or put a password, key or profile contents in arguments,
   environment variables, logs or source control.

## Build and sign

From the repository root, substitute the release's numeric version,
registered bundle ID, fingerprint and profile path. Choose a new output
path. Signing requests an Apple timestamp and requires network access;
opening the local store does not.

```sh
MACOSX_DEPLOYMENT_TARGET=12.0 cargo build --locked --release \
  -p collective-cli --bin collective
./tools/package-macos target/release/collective 0.1.0 \
  org.example.collective 'certificate-fingerprint' \
  /path/to/Collective.provisionprofile target/Collective.app
codesign --verify --strict --all-architectures target/Collective.app
target/Collective.app/Contents/MacOS/collective --version
```

The [packager](../../tools/package-macos) checks the profile's platform,
expiry, App ID, certificate and allowed groups. It renders
[Info.plist](./Info.plist) and the [entitlements](./Collective.entitlements),
embeds the original profile **before** signing with the hardened runtime,
and verifies the signature, team, identifier and signed entitlements.
The layout and permissions are repeatable; timestamped signatures vary.
Notarization and stapling are separate release steps.

```text
Collective.app/Contents/
  Info.plist
  MacOS/collective
  embedded.provisionprofile
  _CodeSignature/CodeResources
```

Install the whole bundle. Run its `Contents/MacOS/collective` directly
or add that directory to `PATH`. Do not extract the executable. A bare
Cargo build, ad hoc signature or system daemon cannot use the provider.
The [native bridge](./Bridge.swift) links into the caller, not a second
executable. A version check is not a Keychain test. Signed, fresh-process
verification on a real Mac remains a [separate gate](https://github.com/timfpark/collective/issues/388).

## Unlock and recover

Use an existing, unlocked login on the original Mac. An unattended command
must already have access without a prompt. No boot helper, root session
or automatic fallback. A screen lock alone need not lock the key service.
The [provider](./Keychain.swift) checks authorization during work and
rejects a required prompt. A failed check ends the lease.

- **Locked, denied or cancelled:** unlock through macOS as the owning user
  and reopen. If the private entitlement is missing, reinstall a correctly
  signed and provisioned build for the same group.
- **Missing item, orphan or failed verification:** stop writes. Check the
  account, Mac and volume. Preserve both the store and Keychain item.
  Never delete or replace either to retry. Recover the original pair or
  restore a verified independent backup. A disk copy alone lacks the key.
- **Uncertain key change:** keep both generations until the owner can
  verify the durable selection. Uninstalling is not permission to retire
  any key. See [ADR 0026](../../docs/adrs/0026-local-store-protection.md#first-use-and-restart).
