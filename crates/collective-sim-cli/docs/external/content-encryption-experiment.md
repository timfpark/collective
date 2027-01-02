# What does protecting a saved file cost?

Keeping three editions of Sam's synthetic folder on a helper costs
**1,467 extra bytes with CTX or 1,587 with AEGIS-256**. The number of
objects and requests stays the same. On this machine AEGIS-256 used
less processor time than CTX, but it does not offer the same commitment
for writer-controlled associated data **when given the prefix directly**.
All AEGIS measurements here use that original mode, not the
[hashed prefix proposed for the next trial](#implementation-screen).

**Experiment only.** [DPC-3b](https://github.com/timfpark/collective/issues/604)
measures two implementations, not a choice of cipher. **Public v1 is
the cost control, never a fallback.** No compression, key delivery,
account store, transport encryption, scorecard change, Holdout, durable
identifier or production enablement.

## What the two private arms protect

Both [codecs](../../src/filesystem/corpus/content/codec.rs) encrypt each
entity, including names and child keys. Authenticated encryption with
associated data (AEAD) also checks the exact unencrypted prefix:
`envelope_version || link_count || sorted links || payload_codec`.
The number of links varies. Neither arm hashes or rewrites that prefix
before supplying it as associated data.

- **`orion_ctx`** uses Orion's experimental XChaCha20-Poly1305 with
  BLAKE2b-256, an instance of [Chan and Rogaway's CTX](https://eprint.iacr.org/2022/1260)
  (CRYPTO 2022). The construction commits to the key, nonce, variable
  associated data and message. Its one 32-byte authenticating commitment
  **replaces** the underlying tag. The nonce takes 24 bytes.
- **`aegis_256`** uses the pure Rust backend with a 32-byte nonce and
  32-byte authentication tag. With the writer's variable-length links
  supplied directly, treat this as a speed comparison, **not** evidence
  of full commitment.

Neither arm has passed independent valid, boundary and rejection vectors.
[DPC-6a vetoed Orion CTX](./dpc-implementation-path.md#why-veto-ctx).
Ordinary XChaCha20-Poly1305 cannot read its single 32-byte commitment.

## Implementation screen

**2027-01-01, [DPC-6a.1 (#691)](https://github.com/timfpark/collective/issues/691):
go for a synthetic interoperability probe only.** Recommend AEGIS-256
with a 32-byte tag and SHA-256 of the prefix. The
[pinned Rust and C interfaces](./dpc-implementation-path.md#draft-aegis-256-path)
support these inputs. They have **not** exchanged these objects.
[ADR 0051](../../../../docs/adrs/0051-aegis-prefix-trial.md) needs human
review and merge before #722. The durable shortlist remains empty.

**Why this differs from `aegis_256`.** Key commitment means a writer
cannot make one cited ciphertext open under two different keys.
[RFC 10032 section 9.1.2](https://www.rfc-editor.org/rfc/rfc10032.html#section-9.1.2)
(IRTF, Informational, September 2026) assumes receiver binding for a
fixed `(associated data, ciphertext, tag)` tuple. Its full commitment
claim for direct input requires that the writer cannot choose the
associated data. Sorting the links does not take that choice away.
For arbitrary associated data the RFC describes hashing it first,
requiring at least 128-bit collision and preimage resistance, and
explicitly names SHA-256. This is a published option to test, not a
proof or an audit of this profile. Neither a matching content identifier
(CID) nor a wrong-key rejection proves commitment.

Both sides must independently hash the exact canonical
`envelope_version || link_count || sorted links || payload_codec` slice.
Use only the 32 raw digest bytes as associated data, not hex, a
reserialization or the hash of the whole object. The 32-byte object
key stays outside the object. Store `nonce[32] || ciphertext || tag[32]`
after the prefix. No digest field, custom tag or alternate binding.

**Size check, not a new measurement.** The unchanged [near-limit case](#complete-stored-bytes)
starts with a 4,194,048-byte first part. The largest [fixture](../../src/filesystem/corpus/content/fixture.rs)
leaf adds one byte on insert, 22 for the [data entity prefix](../../../../spec/formats/draft-entity-v0.md),
six for the linkless envelope and codec, and 64 for nonce and tag.
That gives **4,194,141 bytes**, 163 below the 4 MiB cap, matching the
old AEGIS length, not its bytes or timings. In general the encrypted
input must fit `4,194,304 - actual prefix length - 64` bytes. With
no links that allows 4,194,234 bytes including the entity prefix.
Test the complete frame at 4,194,304 and reject 4,194,305 on both
write and read. Do not shrink the fixture or raise the cap.

### Earlier durable exclusions

The [DPC-3 screen](https://github.com/timfpark/collective/issues/543)
on 2026-12-30 found no qualifying Rust library for Linux and macOS.
Keep that gate for durable use: require a published, independently
reviewed suite **and** evidence covering its implementation, not just
a primitive, test vectors or a specification.
See [ADR 0009](../../../../docs/adrs/0009-self-describing-cids-and-composable-codecs.md)
and [ADR 0010](../../../../docs/adrs/0010-read-access-control-key-distribution-and-revocation.md).

These upstream claims and review limits remain in `durable_exclusions`.
Only the two `unaudited_crate` arms above ran in DPC-3b.

| Suite and release | Platform and implementation constraints | Evidence and exclusion |
| --- | --- | --- |
| AES-256-GCM ([`aes-gcm` 0.11.1](https://docs.rs/aes-gcm/0.11.1/aes_gcm/)) and [RFC 8439](https://www.rfc-editor.org/rfc/rfc8439) ChaCha20-Poly1305 ([`chacha20poly1305` 0.11.0](https://docs.rs/chacha20poly1305/0.11.0/chacha20poly1305/)) | Portable Rust, x86 acceleration. Avoid CPUs with variable-time multiplication. Both take associated data. | The crates cite NCC Group's 2020 implementation review, not an audit of these exact releases. Neither bare suite provides key commitment. |
| [AEGIS-256](https://www.rfc-editor.org/rfc/rfc10032.html#section-9.1.2), direct prefix, 32-byte tag, [`aegis` 0.9.23](https://docs.rs/crate/aegis/0.9.23) | Native backend by default, `pure-rust` and allocation-free in-place API available. | The full commitment condition does not hold for writer-chosen links passed directly. No independent review of this implementation verified. |
| [XChaCha20-Poly1305-BLAKE2b-256 CTX](https://docs.rs/orion/0.18.2/orion/hazardous/cae/xchacha20poly1305blake2b/), [`orion` 0.18.2](https://docs.rs/crate/orion/0.18.2) | Pure Rust 1.87+, caller buffers and associated data, low-level `no_std` API, [Linux tests](https://github.com/orion-rs/orion/blob/master/.github/workflows/daily_tests.yml). | The published Chan/Rogaway CTX design is not review of this code. Upstream labels the feature experimental and explicitly reports no third-party audit. |
| [Generic CTX adapter](https://docs.rs/caead/0.0.1/caead/), [`caead` 0.0.1](https://docs.rs/crate/caead/0.0.1) | `no_std`, caller chooses underlying AEAD and digest. No target matrix established. | One 2023 release. No maintained, independently reviewed concrete suite verified. Do not assemble one here. |
| [C2SP Cobblestone-128 and -256](https://c2sp.org/chunked-encryption), [`cobblestone` 0.3.1](https://docs.rs/crate/cobblestone/0.3.1) and [`purecrypto` 0.10.9](https://docs.rs/crate/purecrypto/0.10.9) | SHA-512 and AES-128/256-GCM, context bound during key derivation. [First](https://github.com/marsavar/cobblestone-rs/blob/main/.github/workflows/ci.yaml) and [second](https://github.com/KarpelesLab/purecrypto/blob/master/.github/workflows/ci.yml) test Linux, macOS and Windows. First requires Rust 1.89+, `getrandom`, feature for 256. | Both disclaim independent human audit. The first reports Wycheproof interoperability tests and partial functional proofs, not independent security review. |
| [UtC](https://docs.rs/cipherbird/2.0.3/cipherbird/fn.committing_encrypt.html) with HKDF and XChaCha20-Poly1305, [`cipherbird` 2.0.3](https://docs.rs/crate/cipherbird/2.0.3) | Prebuilt C++ engine via C ABI. macOS 12+ and glibc 2.35+ Linux on x64/ARM64, Windows 10+ x64. | The [project](https://github.com/Crdzbird/CipherBird) describes an external [audit scope](https://github.com/Crdzbird/CipherBird/blob/main/docs/AUDIT_SCOPE.md), not a completed review. No approval for this native dependency. |
| [AWS Encryption SDK 0x0478 and 0x0578](https://docs.aws.amazon.com/encryption-sdk/latest/developer-guide/algorithms-reference.html), [`aws-esdk` 1.3.0](https://docs.rs/crate/aws-esdk/1.3.0) | AES-256-GCM, HKDF-SHA-512 commitment, optional signature in 0x0578. Rust `std`, AWS-LC and Tokio; [Linux CI](https://github.com/aws/aws-encryption-sdk-dafny/blob/mainline/.github/workflows/library_rust_tests.yml). | [Dafny functional verification](https://docs.aws.amazon.com/encryption-sdk/latest/developer-guide/rust.html) is not independent review of a standalone object cipher. The [message API](https://docs.aws.amazon.com/encryption-sdk/latest/developer-guide/message-format.html) includes wrapped data keys and a bounded UTF-8 context map, not raw object associated data. Do not strip framing or count wrapping as content encryption. |

## Reproduce the measurements

From the repository root, use new output filenames. Run the hardware
command alone. Omit `--output` for JSON on stdout. Exit zero means the
checks and measurements completed, **not** that a profile qualified.

```sh
cargo build --locked --release -p collective-sim-cli
target/release/collective-sim-cli content-encryption-experiment \
  --output "$TMPDIR/dpc3b-sim.json"
target/release/collective-sim-cli content-encryption-experiment \
  --local --output "$TMPDIR/dpc3b-local.json"
target/release/collective-sim-cli content-encryption-experiment \
  | cmp - "$TMPDIR/dpc3b-sim.json"
cargo test --locked -p collective-sim-cli --bin collective-sim-cli \
  filesystem::corpus::content
```

In `content_encryption_experiment` schema 2, each case has `public_v1`,
`private` and `paired_delta`. Look up the last two by arm. Each private
arm has `experiment_only: true`, its audit status, commitment, safety
checks, storage and observations. Deltas are **private minus public**
for the same operation. Keep both reports temporary.

Match `build`, `input_sha256` (compact sorted-key `inputs`) and
`control_roots_sha256` (three binary root content identifiers, or CIDs,
in order). The release run used Rust 1.100.0 (`0ef1bc386`), simulator
0.1.0 and macOS 26.7.4 on an 18-core Apple M5 Max with 128 GiB.
SHA-256 fingerprints:

```text
executable  e47e12400844b392f4573d2f47a38bad5a10ebba69244fe943766720ea4edaab
Cargo.lock  f22d78541d7a4b854b8abc8af1548a27a49e3a49845515b8422737c5b12c0c1b
toolchain   2005a6440b4cf56de43085410f26315d73dece6d34a6d32920669f65f33062c4
small       d10c1bc762a4a3801f006da4bc4d202ff288105f0da229c3631f6c2a037acdb5
typical     c7197e694f5129d21e58a31b8e21c787d9ec86178e97410371f18ae55f378d38
near-limit  72aa7d885aee44327116ab2417cddf32c938cd7aca6b778cf3a7632c9c956024
```

All three input and control root hashes and all public simulated
observations matched the original DPC-3 run at `3748719`.

## What gets checked

The [fixture](../../src/filesystem/corpus/content/fixture.rs) freezes
synthetic bytes before writing. A root names a folder and two aliases
for one sibling file. The folder names a file with a variable first part
and a fixed 19-byte tail. Change one byte at offset 32, then insert one
byte at offset 1. Supply the edited first part; no rechunking. Retain
all three editions. Use [public v1](../../../../spec/formats/public-object-v1.md)
unchanged for the control and separate draft framing for private objects.
These are not durable filesystem schemas.

The private writer draws fresh keys and nonces from a reproducible
ChaCha20 stream per suite, size and purpose. **Disposable synthetic
material only.** No file or key inputs. The reader checks each CID
before parsing, authenticates before using any entity and compares
its required children with visible links. It reopens every edition,
range and sibling offline. The driver recovers 15 distinct keys from
the roots and authenticated indexes, checks reused capabilities and
scans the raw objects and bare-CID requests for every key. It must
also detect a deliberate leak in a separate synthetic buffer.

The [rejection tests](../../src/filesystem/corpus/content/tests.rs)
exercise missing and wrong keys, changed links, header, nonce, ciphertext
and tag, truncation, a keyed reference to plaintext and the exact 4 MiB
raw limit and one over. Recompute CIDs to test failures after hashing.
No partial file on error. No keys, file contents or raw traces in reports.

## Complete stored bytes

Count each CID once, including envelope, visible links, four codec
bytes and the entire payload. Each edit writes four objects (first
part, file, folder and root). It reuses the tail, sibling file and its
data: 200 public bytes, 401 CTX or 425 AEGIS. No account-store overhead,
externally supplied root capability or recipient slots.

| First part (bytes) | Arm | Initial | Replace written | Insert written | Retained | Largest object |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 128 | Public | 864 | 664 | 665 | 2,193 | 227 |
| 128 | CTX | 1,487 | 1,086 | 1,087 | 3,660 | 382 |
| 128 | AEGIS | 1,543 | 1,118 | 1,119 | 3,780 | 390 |
| 65,536 | Public | 66,275 | 66,075 | 66,076 | 198,426 | 65,565 |
| 65,536 | CTX | 66,898 | 66,497 | 66,498 | 199,893 | 65,621 |
| 65,536 | AEGIS | 66,954 | 66,529 | 66,530 | 200,013 | 65,629 |
| 4,194,048 | Public | 4,194,790 | 4,194,590 | 4,194,591 | 12,583,971 | 4,194,077 |
| 4,194,048 | CTX | 4,195,413 | 4,195,012 | 4,195,013 | 12,585,438 | 4,194,133 |
| 4,194,048 | AEGIS | 4,195,469 | 4,195,044 | 4,195,045 | 12,585,558 | 4,194,141 |

For `N` objects and `E` reference occurrences, `(N, E)` is `(7, 7)`
initially, `(4, 6)` per edit and `(15, 19)` retained. Count both aliases.
The 19 references, not the 16 distinct links summed across objects, add
608 key bytes and 19 length bytes **inside** `entity_bytes`. Add a
nonce and exactly one tag per object (`commitment_tag_bytes` for CTX,
`authentication_tag_bytes` for AEGIS). The measured increases reconcile
with `33E + 56N` for CTX and `33E + 64N` for AEGIS. The 4,194,304-byte
cap applies per object, not to the whole import.

## Simulated reads and edit traffic

Five broadband seeds (`1000..=1004`) per profile, each replayed from
scratch. Profile SHA-256 prefixes: direct `f2574ac3d27e`, simulated Tor
`b8a3115014ba`. One provider, separate cold clients and a helper. Use
the simulator's 36-byte `GetObject` request and exact raw response, not
HTTP or a live service. The public control uses
[public read v1](../../../../spec/formats/public-object-read-v1.md);
the private experiments use draft frames. The helper follows verified
links, not file references. Every operation checks the requested CID set.
An integrity, content, path or replay disagreement stops the run.

Wire bytes include both directions once. Cold whole-file reads need
five requests; the 64-byte range `[32, 96)` skips only the tail.
Retained reads reverify locally with zero requests and zero virtual
delay. The helper copies seven objects, then four per edit. Its final
bytes must exactly match the audited inventory. Times below are median
**virtual milliseconds** for whole / range / replacement.

| Case | Arm | Whole / range wire bytes | Initial / replace / insert copy wire bytes | Direct ms | Simulated Tor ms |
| --- | --- | ---: | ---: | ---: | ---: |
| Small | Public | 891 / 808 | 1,116 / 808 / 809 | 109.411 / 88.951 / 88.412 | 1,774.316 / 1,503.080 / 1,057.313 |
| Small | CTX | 1,369 / 1,230 | 1,739 / 1,230 / 1,231 | 109.666 / 89.176 / 88.637 | 1,774.571 / 1,503.305 / 1,057.538 |
| Small | AEGIS | 1,409 / 1,262 | 1,795 / 1,262 / 1,263 | 109.687 / 89.193 / 88.654 | 1,774.592 / 1,503.322 / 1,057.555 |
| Typical | Public | 66,302 / 66,219 | 66,527 / 66,219 / 66,220 | 144.297 / 123.837 / 123.298 | 1,809.202 / 1,537.966 / 1,092.199 |
| Typical | CTX | 66,780 / 66,641 | 67,150 / 66,641 / 66,642 | 144.552 / 124.062 / 123.523 | 1,809.457 / 1,538.191 / 1,092.424 |
| Typical | AEGIS | 66,820 / 66,673 | 67,206 / 66,673 / 66,674 | 144.573 / 124.079 / 123.540 | 1,809.478 / 1,538.208 / 1,092.441 |
| Near limit | Public | 4,194,817 / 4,194,734 | 4,195,042 / 4,194,734 / 4,194,735 | 2,346.172 / 2,325.711 / 2,325.172 | 4,011.077 / 3,739.840 / 3,294.073 |
| Near limit | CTX | 4,195,295 / 4,195,156 | 4,195,665 / 4,195,156 / 4,195,157 | 2,346.427 / 2,325.937 / 2,325.398 | 4,011.332 / 3,740.066 / 3,294.299 |
| Near limit | AEGIS | 4,195,335 / 4,195,188 | 4,195,721 / 4,195,188 / 4,195,189 | 2,346.448 / 2,325.954 / 2,325.415 | 4,011.353 / 3,740.083 / 3,294.316 |

On each profile, CTX added 478 bytes for a cold whole read and 422
for a range or edit. AEGIS added 518 and 454 respectively. The median
paired increase for a cold whole read was about 0.255 ms for CTX and
0.276 ms for AEGIS. This does not price processor time.

## Local hardware

One warmup and 20 checked samples per operation on resident bytes.
Time encoding (including private key and nonce generation) and hashing
or verified reads, not input generation, answer comparison, disk or
simulated transfer. CPU is total process
user plus system time per useful byte. Throughput is useful bytes over
total wall time. Count distinct input files on import, bytes returned
on read and **one** useful byte per edit. The JSON includes each rate,
sample and nearest-rank wall-time p95. Short calls can round to zero
CPU microseconds. Linux and macOS report lifetime peak resident memory
(RSS), including setup and all preceding arms in table order. Do not
subtract these marks to infer codec allocations. Other systems report
`null` for CPU and memory.

| Case | Arm | CPU ns/byte: import / whole / range | Whole MB/s | Replace / insert CPU ns per edit | Whole / replace p95 wall us | Process peak bytes so far |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Small | Public | 33.73 / 32.99 / 61.72 | 33.8 | 4,250 / 4,050 | 5.38 / 3.83 | 3,948,544 |
| Small | CTX | 84.91 / 64.63 / 130.47 | 16.2 | 8,850 / 8,900 | 10.67 / 8.79 | 4,587,520 |
| Small | AEGIS | 49.41 / 39.46 / 85.16 | 26.6 | 5,650 / 5,700 | 6.29 / 6.29 | 4,866,048 |
| Typical | Public | 2.13 / 2.13 / 2,132.81 | 471.3 | 140,150 / 135,050 | 141.42 / 141.71 | 5,881,856 |
| Typical | CTX | 3.82 / 3.72 / 3,922.66 | 269.2 | 265,150 / 255,100 | 249.08 / 272.29 | 6,078,464 |
| Typical | AEGIS | 2.50 / 2.32 / 2,198.44 | 432.7 | 140,850 / 140,950 | 155.79 / 141.54 | 6,193,152 |
| Near limit | Public | 1.73 / 1.85 / 115,318.75 | 533.7 | 7,252,150 / 7,244,900 | 8,208.21 / 7,279.21 | 141,082,624 |
| Near limit | CTX | 3.65 / 3.51 / 241,605.47 | 285.0 | 15,617,700 / 15,740,600 | 14,848.50 / 19,609.33 | 305,414,144 |
| Near limit | AEGIS | 2.36 / 2.29 / 135,460.94 | 436.1 | 9,227,800 / 9,000,000 | 9,797.54 / 10,631.67 | 305,561,600 |

For the typical file, a whole read cost an extra 1.59 ns/byte with CTX
and 0.19 with AEGIS. A short range still authenticates the entire first
part. One build host and three inputs do not qualify a device, layout,
private profile or performance budget.
