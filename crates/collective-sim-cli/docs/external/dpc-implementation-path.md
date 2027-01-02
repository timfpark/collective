# Can another implementation read the private trial bytes?

**Orion CTX remains a no-go.** In DPC-6a
([#637](https://github.com/timfpark/collective/issues/637)), Node.js
read a Rust Brotli leaf and Go opened both kinds of recipient envelope.
Rust read their replies. Recovering the right key does **not** let either
reader decrypt the protected file. We found no maintained independent
decoder for the exact CTX bytes.

## Draft AEGIS-256 path

**2027-01-01, [#691](https://github.com/timfpark/collective/issues/691):
recommend testing, not adopting.** The [commitment and size screen](./content-encryption-experiment.md#implementation-screen)
and recent releases support testing on Linux and macOS. This is
**source inspection**, not a successful open on either platform,
a promise of long-term support or a pass of
[ADR 0040 gate 4](../../../../docs/adrs/0040-provisional-algorithm-selection.md#what-would-allow-qualification-to-start).
The [platform results below](#platform-evidence) are for #637.

**Rust.** Keep the [workspace features](../../../../Cargo.toml) and
[locked versions](../../../../Cargo.lock). For [`aegis` 0.9.23](https://crates.io/api/v1/crates/aegis/0.9.23)
(2026-12-22), `default-features = false` with `pure-rust` explicitly
enabled [skips bundled C](https://docs.rs/crate/aegis/0.9.23/source/build.rs).
Use [`sha2` 0.10.9](https://docs.rs/sha2/0.10.9/sha2/) `Sha256::digest`
on the exact prefix. Pass only this digest as associated data to
[`Aegis256::<32>`](https://docs.rs/crate/aegis/0.9.23/source/src/pure_rust/aegis256.rs)
`encrypt_in_place` / `decrypt_in_place`. Append the detached tag once.
The [release CI plan](https://github.com/jedisct1/rust-aegis/blob/be7fdcee74e3c7ebc3d32c40475f4de1ac262dd2/.github/workflows/ci.yml)
tests this Rust backend without defaults on Ubuntu x86-64 and ARM64. The
[macOS arm64 measurements](./content-encryption-experiment.md#local-hardware)
used the old direct prefix. [CPU selection](https://docs.rs/crate/aegis/0.9.23/source/src/pure_rust/mod.rs)
is at compile time: x86 AES or Arm AES when enabled, otherwise software
([`softaes` 0.1.8](https://docs.rs/crate/softaes/0.1.8/source/src/lib.rs)).

**C, separate opt-in process.** Pin [libsodium 1.0.23](https://github.com/jedisct1/libsodium/releases/tag/1.0.23-RELEASE)
(2026-12-21, `1.0.23-RELEASE`, `b31e160`), not a moving `stable` build.
After successful [`sodium_init()`](https://libsodium.gitbook.io/doc/usage),
use [`crypto_hash_sha256`](https://github.com/jedisct1/libsodium/blob/1.0.23-RELEASE/src/libsodium/include/sodium/crypto_hash_sha256.h)
on the original prefix. The [AEGIS-256 API](https://github.com/jedisct1/libsodium/blob/1.0.23-RELEASE/src/libsodium/include/sodium/crypto_aead_aegis256.h)
takes a 32-byte key and 32-byte public nonce. Pass `nsec = NULL`, the
digest and `adlen = 32`. `crypto_aead_aegis256_encrypt` appends the 32-byte
tag; `crypto_aead_aegis256_decrypt` takes ciphertext and tag together.
Prepend the nonce separately. The C and pure Rust implementations
do not call one another, but share a maintainer (Frank Denis).
Independent code is not independent review.

The release includes ARM64 AEGIS improvements, [Linux CI](https://github.com/jedisct1/libsodium/blob/1.0.23-RELEASE/.github/workflows/ci.yml)
and [macOS arm64 and x86-64 build support](https://github.com/jedisct1/libsodium/blob/1.0.23-RELEASE/dist-build/apple-xcframework.sh).
The [C implementation](https://github.com/jedisct1/libsodium/blob/1.0.23-RELEASE/src/libsodium/crypto_aead/aegis256/aead_aegis256.c)
selects Arm crypto or AES-NI with AVX at runtime when built and
available. [Upstream](https://doc.libsodium.org/secret-key_cryptography/aead/aegis-256)
warns that without hardware AES, performance suffers and side-channel
protection is not guaranteed. Record CPU features and build flags.
Do not infer protection from an OS name or a successful round trip.

### What to verify next

Only human review and merge of [ADR 0051](../../../../docs/adrs/0051-aegis-prefix-trial.md)
allow [#722](https://github.com/timfpark/collective/issues/722). Start
at [Repeat on each host](#repeat-on-each-host) with Rust 1.100.0.
The existing commands cover the old probes, **not** this candidate.
Check the Rust features from the repository root. For C use the full
[Unix build](https://libsodium.gitbook.io/doc/installation) without
link-time optimization. [Bookworm's package](https://packages.debian.org/bookworm/libsodium-dev)
is 1.0.18, too old. Use a provisioned native host without changing the
dev container. Check the loaded library with `sodium_version_string()`
as well as the build metadata.

```sh
cargo tree --locked -p collective-sim-cli --features dpc-trial \
  -e features -i aegis@0.9.23 -i sha2@0.10.9 --depth 2
cc --version
pkg-config --exact-version=1.0.23 libsodium &&
  pkg-config --cflags --libs libsodium
```

Extend the [opt-in probes](../../src/filesystem/corpus/dpc/interop.rs)
and [sizing, seal and open boundary](../../src/filesystem/corpus/content/codec.rs)
under a distinct draft identity. Keep C and Go outside `./tools/check`.
On **both** native hosts repeat Brotli with Node and both recipient
checks with Go 1.27.5. Require Rust and C to open each other's synthetic
file, not just recover its key. Verify the whole-object CID first.
Compare exact bytes, independently computed associated data and plaintext
in both directions, including nonempty writer-chosen links and the
4 MiB boundary. Reject one over, changed prefixes with recomputed CIDs,
wrong keys, damaged frames and the old raw-prefix mode without releasing
plaintext or trying a fallback. Record revision, commands, versions,
OS, architecture, fixture digests and outcomes per host. A cross-build,
default tests or Clippy cannot substitute. Stop on any gap or mismatch.

Only matched results allow [#723](https://github.com/timfpark/collective/issues/723)
to repeat DPC-3b and [DPC-5](./dpc-experiment.md) including the hash.
Neither CTX memory results nor direct-prefix timings transfer.

### Review still required

[RFC 10032](https://www.rfc-editor.org/rfc/rfc10032.html#name-acknowledgments)
(September 2026) records review of the document. The
[sponsor's audit summary](https://www.privateinternetaccess.com/blog/libsodium-audit-results/)
(updated 2021-07-22) covers libsodium 1.0.12 and 1.0.13. AEGIS arrived
in [1.0.19](https://github.com/jedisct1/libsodium/releases/tag/1.0.19-RELEASE)
(2023-09-13). We could not verify an independent audit of either
pinned implementation or this composition. That gap alone need not
stop synthetic checks or measurements. It does block qualification.

At [#638](https://github.com/timfpark/collective/issues/638) require
independent human review of SHA-256 binding for arbitrary writer-chosen
prefixes with the 32-byte AEGIS-256 tag, both implementations and their
selected backends, key and nonce handling, and
[authentication before plaintext release](https://www.rfc-editor.org/rfc/rfc10032.html#section-9.2).
Review the combination too: adaptive Brotli before encryption, visible
metadata and recipient anonymity across grants and revocations with
ML-KEM-768 and the X-Wing comparison. No known veto is waived.

## Platform evidence

2027-01-01, [base `7678e7f`](https://github.com/timfpark/collective/commit/7678e7f15d58a8b45d9f87a1bd3bfb9245a12e2b)
plus the [test-only probes](../../src/filesystem/corpus/dpc/interop.rs).
`Cargo.lock` SHA-256:
`4682d70afb5aced1c6fb47c7828f2d717eb3ae7bc7b6f85c615aadfff03f859c`.
The two CI results are for the **base**, not runs of the new probes.

| Environment | Observed | Not verified |
| --- | --- | --- |
| Local macOS 26.7.5 (25G450), arm64, Rust 1.100.0 (`0ef1bc386`), Cargo 1.100.0 (`3acc79c0c`) | Locked `dpc-trial` debug build and all 26 selected tests passed, including CTX, both recipient mechanisms, Node.js 26.15.1 (Brotli 1.2.1) and Go 1.27.5 `darwin/arm64`. | Intel Mac, other OS/toolchain versions, independent CTX open. |
| [Linux CI](https://github.com/timfpark/collective/actions/runs/53166864668/job/164639771423), `ubuntu-latest` | [Repository checks](../../../../.github/workflows/ci.yml) passed in the [Bookworm container](../../../../.devcontainer/Dockerfile) configured for Rust 1.100.0 and Node 24. [Check plan](../../../../tools/check) runs all-feature Clippy for this crate, including Brotli and HPKE. Default `cargo test --locked` exercises CTX. | No `dpc-trial` execution in that job. Runner architecture, exact OS and Node patch not observed. The Go helper cross-built for `linux/amd64` on the Mac; no native Linux interop run. |
| [macOS CI](https://github.com/timfpark/collective/actions/runs/53166864610/job/164639771469), `macos-15` | [Bridge checks](../../../../.github/workflows/macos.yml) passed with `macos-cold-io`. | The selected benchmark and preflight tests do not exercise the DPC matrix. No inference about runner architecture or exact OS patch. |

Upstream test configurations are maintenance evidence, not results for
our [locked features](../../../../Cargo.toml). [Brotli 9.1.6](https://docs.rs/crate/brotli/9.1.6)
with `brotli-decompressor` 6.4.2 has [Ubuntu CI](https://github.com/dropbox/rust-brotli/blob/master/.github/workflows/ci.yml).
[Orion's daily Ubuntu tests](https://github.com/orion-rs/orion/blob/master/.github/workflows/daily_tests.yml)
include experimental features. [HPKE CI](https://github.com/rozbb/rust-hpke/blob/main/.github/workflows/ci.yml)
tests on Ubuntu and macOS, including ML-KEM and all features. RustCrypto
tests [ML-KEM](https://github.com/RustCrypto/KEMs/blob/master/.github/workflows/ml-kem.yml)
on Ubuntu including Arm and [X-Wing](https://github.com/RustCrypto/KEMs/blob/master/.github/workflows/x-wing.yml)
on Ubuntu. None guarantees long-term decoding or an independent audit.

## Repeat on each host

From the repository root, record OS release, architecture and versions.
Use the [existing trial features](../../Cargo.toml), not default tests
alone. The first command group needs Rust and Node, not Go.

```sh
uname -srm
rustc -Vv
cargo -V
node -p '[process.version, process.versions.brotli]'
cargo test --locked -p collective-sim-cli --features dpc-trial \
  --bin collective-sim-cli -- --nocapture filesystem::corpus::dpc:: \
  filesystem::corpus::compression:: filesystem::corpus::content:: \
  recipient::tests::
```

**Optional Go check, outside `./tools/check`.** Use Go 1.27.5 on `PATH`.
Only the standard library is needed. The ignored test runs the helper
once per profile and fails if either direction fails.

```sh
go version
go vet crates/collective-sim-cli/tests/dpc/recipient.go
cargo test --locked -p collective-sim-cli --features dpc-trial \
  --bin collective-sim-cli -- --ignored --nocapture \
  filesystem::corpus::dpc::interop::recipient_envelopes_with_go
```

For the build-only check run `GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build`
with `-o "$TMPDIR/recipient-linux-amd64"` and the same Go file.

## What crossed the language boundary?

Each pipe carries a 35-byte draft SHA-256 content identifier (CID)
followed by one raw object. Check the CID **before** parsing. The sizes
below exclude that leading CID. Match these SHA-256 digests of the
deterministic Rust objects, not the fresh randomized Go ciphertexts.

```text
Brotli     60 B  a7ffda94efd33839ec00feeda57642873e5b7c63a207ec7abfdc7793fd0b0082
ML-KEM   2463 B  9e6a3d57097cc870aae27200cd7539fd5f6b5dcb1f49da695fece41e2ca647a8
X-Wing   2527 B  2d4517a22e15121e3c31379648ce51bf8119e500486143e15538cc7cfd1d7024
```

**Brotli.** The [adaptive writer](../../src/filesystem/corpus/compression/codec.rs)
compressed 8,192 copies of byte 42 as one [draft data entity](../../../../spec/formats/draft-file-v0.md)
(8,216 bytes). [Node's independent check](../../tests/dpc/brotli.mjs)
checked framing, window bits 20, full input consumption and exact bounded
output. Its quality-4, window-20 reply matched all 60 bytes, including
the 50-byte stream. One example does not establish reproducible encoder
output across files, platforms or upgrades.

**Recipient envelopes.** The [DPC-5 writer](../../src/filesystem/corpus/dpc/codec.rs)
also encrypted that leaf with CTX. For each arm the [DPC-4 wrapping code](../../src/recipient/envelope.rs)
granted two synthetic readers the same keyed reference. Both languages
derive test key pairs from 64 repetitions of byte 1 or 2. The profile
is supplied separately, never inferred from the wire.

| `hpke` 0.15.3 arm | [Go `crypto/hpke`](https://pkg.go.dev/crypto/hpke@go1.27.5) | Encapsulation | Slot including two-byte length |
| --- | --- | ---: | ---: |
| `MlKem768` (`ml-kem` 0.3.8) | `MLKEM768` | 1,088 B | 1,175 B |
| `XWing` (`x-wing` 0.1.1, same ML-KEM, `x25519-dalek` 3.0.0) | `MLKEM768X25519` | 1,120 B | 1,207 B |

The [Go probe](../../tests/dpc/recipient.go) reconstructs the entire
[draft envelope](../../../../spec/formats/draft-namespaced-access-envelope-v0.md)
byte for byte, including the visible link, repeated target, ordered
slots and empty subgroup and roster fields. Each slot uses single-shot
HPKE Base, HKDF-SHA256, ChaCha20-Poly1305, the exact info string
`Collective DPC-4 synthetic access grant` and the binary target CID as
associated data. Use `NewRecipient` and `NewSender`: Go's one-call
helpers omit associated data.

Each reader opened exactly one distinct slot. Both yielded the same
69 bytes (keyed tag, target CID, length and 32-byte key). Removing
associated data in a fresh context failed. Go wrapped the recovered
grant again, sorted the slots and returned its own envelope and CID.
Rust scanned both slots per reader and matched the original capability,
including the key. This checks real grants, not all sizes, failure
cases, key backups or subgroups. Only Rust opened the CTX leaf.

## Which X-Wing bytes match?

**Resolved for the tested bytes.** [`hpke` cites revision 10](https://docs.rs/crate/hpke/0.15.3)
and [`x-wing` cites 06](https://docs.rs/x-wing/0.1.1/x_wing/).
Appendix C in [06](https://www.ietf.org/archive/id/draft-connolly-cfrg-xwing-kem-06.txt)
and [10](https://www.ietf.org/archive/id/draft-connolly-cfrg-xwing-kem-10.txt)
is byte-identical after decoding the hex. The change to SHAKE256 output
lengths in bits rather than bytes still requests 96 expansion bytes.
This is not a claim about every revision, invalid input or HPKE key
derivation rule.

The Rust known-answer test reproduces all three sets of
`seed || sk || pk || eseed || ct || ss` (32, 32, 1,216, 64, 1,120
and 32 bytes). The input pairs are the first 288 bytes of SHAKE128
on empty input. Import `sk` directly; do not derive another key from it.
Supply `eseed` for encapsulation and check decapsulation too. The full
7,488-byte transcript hashed to
`d8927a530f1621bfaaae93b831dbc1606fa537c8845aeef99e21789a6933d30f`.
Independently compare both published transcripts and reproduce the
expected hash without running Rust:

```sh
node --input-type=module <<'JS'
import assert from 'node:assert/strict';
import {createHash} from 'node:crypto';
const url = 'https://www.ietf.org/archive/id/draft-connolly-cfrg-xwing-kem';
const fields = /^(?:seed|sk|pk|eseed|ct|ss)?[ \t]+([a-f0-9]+)\s*$/gm;
const drafts = [];
for (const rev of ['06', '10']) {
  const response = await fetch(`${url}-${rev}.txt`);
  assert.ok(response.ok);
  const text = (await response.text()).split(/^Appendix C\./m)[1]
    .split(/^Appendix D\./m)[0];
  const hex = Array.from(text.matchAll(fields), m => m[1]).join('');
  const bytes = Buffer.from(hex, 'hex');
  assert.equal(bytes.length, 7488);
  drafts.push(bytes);
  console.log(rev, createHash('sha256').update(bytes).digest('hex'));
}
assert.ok(drafts[0].equals(drafts[1]));
JS
```

## Why veto CTX?

The [Rust adapter](../../src/filesystem/corpus/content/codec.rs) passes
the original envelope, links and codec header as associated data.
[Orion 0.18.2](https://docs.rs/crate/orion/0.18.2) marks its
[XChaCha20-Poly1305-BLAKE2b-256 CTX](https://docs.rs/orion/0.18.2/orion/hazardous/cae/xchacha20poly1305blake2b/)
experimental, permits breaking changes in patch releases and reports no
third-party audit. The 24-byte nonce precedes ciphertext and **one**
32-byte commitment **instead of** the original authentication tag.

- [libsodium](https://doc.libsodium.org/secret-key_cryptography/aead)
  and [Go `NewX`](https://pkg.go.dev/golang.org/x/crypto/chacha20poly1305@v0.62.0)
  offer ordinary XChaCha20-Poly1305 with a 16-byte tag, not CTX.
- The [C# vector generator](https://github.com/brycx/CTXTestVectors/blob/2b79633733fddf359a97ebb21c661dc1e5a3f3e8/CTXTestVectors/CTX.cs)
  records both tags and supplies no decoder. The [Go CTX comparison](https://github.com/gosuda/pqc/blob/97ee93484d1d1e69ff9b340ef43137b4370e84e3/internal/boxaead/boxaead.go)
  retains 16 bytes and appends another 32. Neither accepts Orion framing.

Do not invent a tag adapter, substitute ordinary encryption or fall
back to plaintext. The earlier **direct-prefix** AEGIS-256 comparison
also remains excluded for writer-controlled links.
The [separate review and qualification gates](../../../../docs/adrs/0040-provisional-algorithm-selection.md#qualification-rollout-and-retirement)
still apply even if a replacement passes these probes.
