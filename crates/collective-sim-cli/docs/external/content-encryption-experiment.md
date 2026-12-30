# What does protecting a saved file cost?

**Inconclusive: no eligible private implementation in this screen.**
We can price an unencrypted copy, not yet tell Sam the extra cost of
letting a helper keep that copy without reading it. **Public v1 is a cost
control, never a private fallback.** In all three workloads `private`
and `paired_delta` are `null`, not zero. No private safety check passed
by omission.

This is [DPC-3](../../../../docs/adrs/0036-private-saves-and-adaptive-compression.md#qualification-and-migration).
No compression, key delivery, account store, transport encryption,
scorecard change, Holdout, durable assignment or production enablement.

## Implementation screen

Screened 2026-12-30 for a maintained Rust library usable on Linux and
macOS. Require a published, independently reviewed suite **and** evidence
covering its implementation, not just a primitive, test vectors or a
specification. Require a standalone, bounded authenticated encryption
with associated data (AEAD) interface. It must bind the exact visible
envelope, including link count and sorted links, and codec header.
**Key commitment** means one cited ciphertext cannot open under two
different keys, even with a malicious publisher. A wrong-key test alone
cannot establish this. See [ADR 0009](../../../../docs/adrs/0009-self-describing-cids-and-composable-codecs.md)
and [ADR 0010](../../../../docs/adrs/0010-read-access-control-key-distribution-and-revocation.md).

These are upstream claims and review limits, not local platform tests
or a claim that no other implementation exists. Nothing below ran.

| Suite and release | Platform and implementation constraints | Evidence and exclusion |
| --- | --- | --- |
| AES-256-GCM ([`aes-gcm` 0.11.1](https://docs.rs/aes-gcm/0.11.1/aes_gcm/)) and [RFC 8439](https://www.rfc-editor.org/rfc/rfc8439) ChaCha20-Poly1305 ([`chacha20poly1305` 0.11.0](https://docs.rs/chacha20poly1305/0.11.0/chacha20poly1305/)) | Portable Rust, x86 acceleration. Avoid CPUs with variable-time multiplication. Both take associated data. | The crates cite NCC Group's 2020 implementation review, not an audit of these exact releases. Neither bare suite provides key commitment. |
| [AEGIS-256](https://www.rfc-editor.org/rfc/rfc10032.html#section-9.1.2), 32-byte tag, [`aegis` 0.9.23](https://docs.rs/crate/aegis/0.9.23) | Native backend by default, `pure-rust` and allocation-free in-place API available. [CI](https://github.com/jedisct1/rust-aegis/blob/master/.github/workflows/ci.yml) includes Linux x86-64 and ARM64. | The RFC documents independent review of the scheme and distinguishes receiver binding from full commitment with variable associated data. No independent review of this implementation verified. Do not add a custom binding step. |
| [XChaCha20-Poly1305-BLAKE2b-256 CTX](https://docs.rs/orion/0.18.2/orion/hazardous/cae/xchacha20poly1305blake2b/), [`orion` 0.18.2](https://docs.rs/crate/orion/0.18.2) | Pure Rust 1.87+, caller buffers and associated data, low-level `no_std` API, [Linux tests](https://github.com/orion-rs/orion/blob/master/.github/workflows/daily_tests.yml). | The published Chan/Rogaway CTX design is not review of this code. Upstream labels the feature experimental and explicitly reports no third-party audit. |
| [Generic CTX adapter](https://docs.rs/caead/0.0.1/caead/), [`caead` 0.0.1](https://docs.rs/crate/caead/0.0.1) | `no_std`, caller chooses underlying AEAD and digest. No target matrix established. | One 2023 release. No maintained, independently reviewed concrete suite verified. Do not assemble one here. |
| [C2SP Cobblestone-128 and -256](https://c2sp.org/chunked-encryption), [`cobblestone` 0.3.1](https://docs.rs/crate/cobblestone/0.3.1) and [`purecrypto` 0.10.9](https://docs.rs/crate/purecrypto/0.10.9) | SHA-512 and AES-128/256-GCM, context bound during key derivation. [First](https://github.com/marsavar/cobblestone-rs/blob/main/.github/workflows/ci.yaml) and [second](https://github.com/KarpelesLab/purecrypto/blob/master/.github/workflows/ci.yml) test Linux, macOS and Windows. First requires Rust 1.89+, `getrandom`, feature for 256. | Both disclaim independent human audit. The first reports Wycheproof interoperability tests and partial functional proofs, not independent security review. |
| [UtC](https://docs.rs/cipherbird/2.0.3/cipherbird/fn.committing_encrypt.html) with HKDF and XChaCha20-Poly1305, [`cipherbird` 2.0.3](https://docs.rs/crate/cipherbird/2.0.3) | Prebuilt C++ engine via C ABI. macOS 12+ and glibc 2.35+ Linux on x64/ARM64, Windows 10+ x64. | The [project](https://github.com/Crdzbird/CipherBird) describes an external [audit scope](https://github.com/Crdzbird/CipherBird/blob/main/docs/AUDIT_SCOPE.md), not a completed review. No approval for this native dependency. |
| [AWS Encryption SDK 0x0478 and 0x0578](https://docs.aws.amazon.com/encryption-sdk/latest/developer-guide/algorithms-reference.html), [`aws-esdk` 1.3.0](https://docs.rs/crate/aws-esdk/1.3.0) | AES-256-GCM, HKDF-SHA-512 commitment, optional signature in 0x0578. Rust `std`, AWS-LC and Tokio; [Linux CI](https://github.com/aws/aws-encryption-sdk-dafny/blob/mainline/.github/workflows/library_rust_tests.yml). | [Dafny functional verification](https://docs.aws.amazon.com/encryption-sdk/latest/developer-guide/rust.html) is not independent review of a standalone object cipher. The [message API](https://docs.aws.amazon.com/encryption-sdk/latest/developer-guide/message-format.html) includes wrapped data keys and a bounded UTF-8 context map, not raw object associated data. Do not strip framing or count wrapping as content encryption. |

Before admitting a private arm, require explicit limits and budgets per
device and workload. Use only disposable, isolated test keys. Prove fresh
keys for the changed part and every ancestor, unchanged sibling keys and
bytes, and exact offline reads of every edition. Audit the helper for
keys with a deliberate leak control. Require rejection without output of
absent or wrong keys, damaged authentication or commitment, altered links
and headers with recomputed content identifiers (CIDs), and reference
downgrades. **These private checks remain unmeasured.** Never substitute
the simulation cipher or count the public tests as private evidence.

## Reproduce the control

From the repository root, use new output filenames. Run the hardware
command alone. Omit `--output` for JSON on stdout. Exit zero means the
control ran, **not** that a private implementation qualified.

```sh
cargo build --locked --release -p collective-sim-cli
target/release/collective-sim-cli content-encryption-experiment \
  --output "$TMPDIR/dpc3-sim.json"
target/release/collective-sim-cli content-encryption-experiment \
  --local --output "$TMPDIR/dpc3-local.json"
target/release/collective-sim-cli content-encryption-experiment \
  | cmp - "$TMPDIR/dpc3-sim.json"
cargo test --locked -p collective-sim-cli --bin collective-sim-cli \
  filesystem::corpus::content
```

Match `build`, each `input_sha256` (compact sorted-key `inputs`) and
`control_roots_sha256` (three binary root CIDs in order). The release
run below used Rust 1.100.0 (`0ef1bc386`), simulator 0.1.0, macOS 26.7.4
on an 18-core Apple M5 Max with 128 GiB. SHA-256 fingerprints:

```text
executable  b613accfa4c0fdf9b33bd3ec0a6554de19b70eb636b29eb5e3e9c43e4cccbed1
Cargo.lock  43dc83c1ed09cf52ff89fb05106006cd2eb3ebf09cc9fcaa16579f0dedaf085f
small       d10c1bc762a4a3801f006da4bc4d202ff288105f0da229c3631f6c2a037acdb5
typical     c7197e694f5129d21e58a31b8e21c787d9ec86178e97410371f18ae55f378d38
near-limit  72aa7d885aee44327116ab2417cddf32c938cd7aca6b778cf3a7632c9c956024
```

The [fixture](../../src/filesystem/corpus/content/fixture.rs) freezes
synthetic bytes before writing. A root names a folder and two aliases
for one sibling file. The folder names a file with a variable first part
and a fixed 19-byte tail. Change one byte at offset 32, then insert one
byte at offset 1. Supply the edited first part; no rechunking. Retain
all three editions. These are test-only application fields inside
[public v1](../../../../spec/formats/public-object-v1.md), not durable
filesystem schemas. No commits, keys, raw traces or file contents in
the reports.

## Complete stored bytes

Count each CID once across retained versions. Include the envelope,
visible links, four codec bytes, entity fields and references. Each edit
writes four objects (first part, file, folder and root) and reuses three
(tail, sibling file and its data, 200 bytes). No public key, nonce,
authentication or commitment bytes. No account-store overhead.

| First part (bytes) | Initial, 7 objects | Replace written | Insert written | Retained, 15 objects | Private delta |
| --- | ---: | ---: | ---: | ---: | --- |
| 128 | 864 | 664 | 665 | 2,193 | Unknown |
| 65,536 | 66,275 | 66,075 | 66,076 | 198,426 | Unknown |
| 4,194,048 | 4,194,790 | 4,194,590 | 4,194,591 | 12,583,971 | Unknown |

**Framing arithmetic only, not private measurements.** For `N` objects
and `E` reference occurrences, add `E` child keys, not one per distinct
visible link. `(N, E)` is `(7, 7)` initially, `(4, 6)` per edit and
`(15, 19)` retained. With 32-byte keys that is 224, 192 and 608 bytes
before any key-length framing. The externally supplied root capability
and recipient slots are separate. Count each suite's stored fields once:

- Orion CTX specifies a 24-byte nonce and **one** 32-byte authenticating
  commitment per object. Those fields and the keys alone add 616 bytes
  initially, 416 per edit and 1,448 retained, holding other widths fixed.
- Cobblestone-256 stores a 24-byte salt, 32-byte commitment and 16 bytes
  per chunk, including the final short or empty chunk. No separate stored
  nonce. For an entity of `L` bytes including keys, count
  `1 + floor(L / 16384)` tags. The initial near-limit leaf alone would
  grow from 4,194,076 to 4,198,228 bytes, exceeding the 4 MiB object cap.
  Reject that pairing rather than silently changing the input.

## Simulated reads and edit traffic

Five broadband seeds (`1000..=1004`) per profile, each replayed from
scratch. Profile SHA-256 prefixes: direct `f2574ac3d27e`, simulated Tor
`b8a3115014ba`. One provider, separate cold clients and a helper. Use
the simulator's 36-byte `GetObject` request and exact raw response, not
HTTP or a live service. The helper follows verified links, not file
references. Every operation checks the requested CID set. An integrity,
content, path or replay disagreement stops the run.

Wire bytes include both directions once. Medians below are **virtual
milliseconds**, whole file / 64-byte range `[32,96)` / replacement.
The range saves one tail request, not part of the first object. Retained
reads reverified the same bytes locally with zero requests or virtual
delay. This says nothing about processor time.

| Case | Whole / range wire bytes | Initial / replace / insert copy wire bytes | Direct ms | Simulated Tor ms |
| --- | ---: | ---: | ---: | ---: |
| Small | 891 / 808 | 1,116 / 808 / 809 | 109 / 89 / 88 | 1,774 / 1,503 / 1,057 |
| Typical | 66,302 / 66,219 | 66,527 / 66,219 / 66,220 | 144 / 124 / 123 | 1,809 / 1,538 / 1,092 |
| Near limit | 4,194,817 / 4,194,734 | 4,195,042 / 4,194,734 / 4,194,735 | 2,346 / 2,326 / 2,325 | 4,011 / 3,740 / 3,294 |

## Local hardware

One warmup and 20 checked samples per operation on resident bytes.
Time encoding and hashing or verified reads, not input generation,
answer comparison, disk or simulated transfer. CPU is total process
user plus system time per useful byte. Throughput is useful bytes over
total wall time. Count distinct input files on import, bytes returned
on read and **one** useful byte per edit. The JSON includes each rate,
sample and nearest-rank wall-time p95. Short calls can round to zero
CPU microseconds. Linux and macOS report lifetime peak resident memory,
including setup and earlier operations, not incremental allocation.
Other systems report `null` for CPU and memory.

| Case | CPU ns/byte: import / whole / range | Whole MB/s | Replace / insert CPU ns per edit | Whole / replace p95 wall us | Process peak bytes through case |
| --- | ---: | ---: | ---: | ---: | ---: |
| Small | 27.22 / 25.17 / 51.56 | 44.9 | 2,850 / 2,900 | 4.38 / 2.63 | 3,719,168 |
| Typical | 1.80 / 1.79 / 1,841 | 560.0 | 118,900 / 118,150 | 118 / 121 | 4,800,512 |
| Near limit | 1.87 / 1.82 / 113,780 | 548.4 | 7,414,800 / 7,322,200 | 7,901 / 7,837 | 143,884,288 |

These observations describe one build host and three fixed inputs.
They do not qualify a device, layout, private profile or performance
budget. Keep both JSON reports temporary, outside the scorecard.
