# How much does it cost to grant offline access?

**No-go for both profiles.** Sam can give a new reader the key to one
album without rewriting any files. In this experiment a blind helper
can restore the bytes after Sam's computer stops. But we lack independent
evidence that the complete envelope hides who can read it. A successful
open is not that evidence. [ADR 0010](../../../../docs/adrs/0010-read-access-control-key-distribution-and-revocation.md)
and [ADR 0036](../../../../docs/adrs/0036-private-saves-and-adaptive-compression.md)
require it before selection.

## Reproduce DPC-4

From the repository root, use new output paths. Run the two local
benchmarks separately, one process at a time, on the same machine.

```sh
cargo build --locked --release -p collective-sim-cli --features recipient-trial
target/release/collective-sim-cli recipient-experiment \
  --seeds 1000..=1004 --output "$TMPDIR/grants.json"
target/release/collective-sim-cli recipient-experiment \
  --benchmark mlkem768 --output "$TMPDIR/mlkem768.json"
target/release/collective-sim-cli recipient-experiment \
  --benchmark xwing --output "$TMPDIR/xwing.json"
```

All keys and files are synthetic and reproducible, **not secret**.
No input files, live peers, real accounts, new format identifiers or
changes to `collective`. Omit `--output` for sorted JSON on stdout.
Exit 0 means the measurement ran, **not** that a profile qualifies.
Read `decision`, `blockers` and each candidate's `eligibility`. Missing
counters, exceeded limits or failed checks stop the run. Neither report
is a scorecard. Only Smoke seeds are available. See the separate
[retained access checks](./reports.md#retained-access-and-revocation)
for authorization through draft commit envelopes.

## What the libraries supply

Both arms use the single-shot Base mode of Hybrid Public Key Encryption
([HPKE, RFC 9180](https://www.rfc-editor.org/rfc/rfc9180.html)) in
[`hpke` 0.15.3](https://docs.rs/crate/hpke/0.15.3). Hold key derivation
(`hkdf` 0.13.0, SHA-256) and authenticated wrapping
(`chacha20poly1305` 0.11.0) fixed. Only the key encapsulation mechanism
(KEM) changes:

| Arm | Published basis | Locked implementation |
| --- | --- | --- |
| `mlkem768` | ML-KEM-768, [FIPS 203](https://csrc.nist.gov/pubs/fips/203/final) with the [HPKE extension draft](https://www.ietf.org/archive/id/draft-ietf-hpke-pq-04.html) | `MlKem768`, [`ml-kem` 0.3.8](https://docs.rs/crate/ml-kem/0.3.8) |
| `xwing` | [X-Wing draft](https://www.ietf.org/archive/id/draft-connolly-cfrg-xwing-kem-10.html), ML-KEM-768 plus classical X25519 | `XWing`, [`x-wing` 0.1.1](https://docs.rs/x-wing/0.1.1/x_wing/), same `ml-kem`, `x25519-dalek` 3.0.0. The library does the combination. |

These are pure Rust with caller-supplied randomness. `ml-kem` documents
accelerated x86 and little-endian Arm paths and portable code. The
workspace pins Rust 1.100.0. Process counters require Linux or macOS.
Only macOS Arm was measured here. Do not infer device support or speed
from a portable implementation.

- **Interoperability:** the [upstream tests](https://docs.rs/crate/hpke/0.15.3/source/src/kat_tests.rs)
  use HPKE PQ vectors `6433c8f` and hybrid vectors `defafa2`. Locally we
  round-trip serialized cards, slots and recovery keys in the same library.
  The extensions are drafts: `hpke` cites X-Wing revision 10 but `x-wing`
  describes revision 06. [DPC-6a](./dpc-implementation-path.md#which-x-wing-bytes-match)
  matched all three published vectors and exchanged complete two-reader
  envelopes with [Go 1.27.5](https://pkg.go.dev/crypto/hpke@go1.27.5)
  in both arms. That separate check does not qualify the whole profile.
- **Review:** `hpke` cites [Cloudflare's internal review](https://blog.cloudflare.com/using-hpke-to-encrypt-request-payloads/)
  of **0.8**, not this version. Both RustCrypto KEM packages above warn
  that they lack independent audits. Neither standardization of ML-KEM
  nor absence of literal identifiers establishes recipient anonymity,
  including across additions and revocations. Both profiles are blocked.
- **Subgroups unsupported:** the [draft](../../../../spec/formats/draft-namespaced-access-envelope-v0.md)
  allows a second envelope level. A link is not a reviewed way to
  distribute and rotate a role key. Neither point-to-point profile
  supplies that arrangement. No invented group protocol or savings.

## What readers and helpers get

The [fixed folder](../../src/recipient/folder.rs) has an album with two
photos and a separate recording. Use the uncompressed draft encryption
stand-in throughout, not a candidate file cipher. Each parent carries
keys only for its children. Hold the exact protected bytes fixed across
arms. An edition has five objects (1,073 bytes). A one-byte correction
creates three objects (800 bytes): the changed photo, album and root,
each with a fresh key. Reuse the other photo and recording.

1. Give 1, 5 or 1,000 readers the first root. Add one reader by replacing
   the entire envelope with fresh slots for everyone, not the root.
2. Give a different guest just the old album. The guest opens both
   photos offline, not the parent, sibling or subsequent correction.
3. Revoke the added reader for the edited edition. Check denial even
   with all new bytes and every key from the first edition. This is
   **forward only**: old copies and unchanged objects remain readable
   with prior keys. Network admission does not confer read permission
   and must be withdrawn separately.
4. Stop the publisher. Restore the latest edition to a clean store
   from the restarted blind helper. Supply a separately retained
   authorized reader credential. Reopen without a service. A bare content
   identifier (CID), an unrelated key or an incomplete archive won't do.
   This measures key recovery, not a secure backup file or key service.

Each [slot](../../src/recipient/envelope.rs) wraps a 69-byte capability:
the existing tagged reference with target CID and 32-byte key. Bind
the exact binary CID again as authenticated associated data. Check the
inner target after opening. Base mode does not authenticate the sender:
the experiment supplies a trusted starting envelope CID. The helper gets
only CIDs and raw objects. Verify the CID before parsing. Hosts can see
links, reuse, sizes, codec headers and request patterns. Unpadded slot
counts are exact here and bound the audience. Canonical sorting, checking
for literal key and content markers, and trying **all** slots even on a
hit prove neither constant time nor anonymity.

## Bytes and limits

Sizes below use serialized keys, not expanded runtime state. A record
includes the encapsulation, wrapped reference, 16-byte tag and two-byte
length. Add 112 bytes plus the variable-length slot count per envelope.
The 4,194,304-byte draft object limit sets the following capacities.
Boundary tests use inert records at size and one over, not timed grants.

| Arm | Public / private key | Encapsulation | Record | Last fit: slots / bytes | First unsupported: slots / required bytes |
| --- | ---: | ---: | ---: | ---: | ---: |
| ML-KEM | 1,184 / 64 | 1,088 | 1,175 | 3,569 / 4,193,689 | 3,570 / 4,194,864 |
| X-Wing | 1,216 / 32 | 1,120 | 1,207 | 3,474 / 4,193,232 | 3,475 / 4,194,439 |

Initial grant, one envelope plus one key pair per reader. Keys are
**not** stored with the grant. Count first-time public card exchange
separately (`new_card_bytes`). Do not sum existing keys again on update.

| Arm | Readers | Envelope | With keys | With keys per reader |
| --- | ---: | ---: | ---: | ---: |
| ML-KEM | 1 | 1,288 | 2,536 | 2,536 |
| X-Wing | 1 | 1,320 | 2,568 | 2,568 |
| ML-KEM | 5 | 5,988 | 12,228 | 2,445.6 |
| X-Wing | 5 | 6,148 | 12,388 | 2,477.6 |
| ML-KEM | 1,000 | 1,175,114 | 2,423,114 | 2,423.114 |
| X-Wing | 1,000 | 1,207,114 | 2,455,114 | 2,455.114 |

## Transfer and offline work

`recipient_experiment` schema 1, simulator 0.1.0, broadband, five paired
seeds. Each ran twice with equal traces, counters and recovered bytes.
Direct is a synthetic cost comparison, **not** a route for private data.
One helper pulls missing objects by visible links, pins each grant and
flushes within 8 MiB. Count one round trip per serial request. The wire
bytes include requests and replies and were identical on both links.
No card exchange, discovery or fan-out to all readers is simulated.

Community case. Times are virtual p95 milliseconds, direct / simulated
Tor. The last row starts empty. Slot attempts are local for each opener,
including a non-recipient. Reopening retained objects took zero trips.

| Action | Slots tried | Trips | ML-KEM bytes | X-Wing bytes | ML-KEM ms | X-Wing ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Initial | 1,000 | 6 | 1,176,403 | 1,208,403 | 761 / 2,689 | 778 / 2,707 |
| Add | 1,001 | 1 | 1,176,325 | 1,208,357 | 650 / 901 | 667 / 918 |
| Album only | 1 | 1 | 1,324 | 1,356 | 24 / 277 | 24 / 277 |
| Revoke and edit | 1,000 | 4 | 1,176,058 | 1,208,058 | 717 / 1,694 | 734 / 1,711 |
| Recover latest | 1,000 | 6 | 1,176,403 | 1,208,403 | 763 / 2,655 | 780 / 2,672 |

Keeping all four grants cost 3,529,678 / 3,625,742 object bytes plus
140 bytes of pins. Just the latest needed 1,176,187 / 1,208,187 plus a
35-byte pin. Adding one reader sent **no new content** but still cost
over a megabyte. If all 1,000 readers independently downloaded the first
envelope once, that alone would exceed one gigabyte in either arm.

## Local cost

`recipient_benchmark` schema 1. Match `payload_sha256` (prefix
`dcadd444ed52`) and each `archive_sha256` with the simulation. They
hash the ordered binary CIDs. The community archives start `697604255e9b`
and `b2a80edc5de7`. Apple M5 Max, 18 cores, 128 GiB, macOS 26.7.4,
Rust 1.100.0 (`0ef1bc386`), release. One warmup then nine serial
repetitions on resident bytes. Nearest-rank p95 is the maximum. Trial
limits: 2 s wall and 1 s process CPU per operation, 256 MiB peak resident
memory per process, not product thresholds.

Initial grant, microseconds. Creation includes wrapping, sorting, framing
and hashing, not key generation. Opening includes verification, the
full scan and reading the edition. CPU is user plus system time.

| Arm | Readers | Create wall p50 / p95 | Open wall p50 / p95 | Create / open CPU p95 |
| --- | ---: | ---: | ---: | ---: |
| ML-KEM | 1 | 11.5 / 13.7 | 28.5 / 29.9 | 15 / 31 |
| X-Wing | 1 | 48.1 / 50.4 | 71.2 / 75.7 | 51 / 77 |
| ML-KEM | 5 | 51.3 / 53.8 | 73.7 / 76.5 | 53 / 77 |
| X-Wing | 5 | 234.2 / 237.0 | 289.5 / 291.9 | 238 / 292 |
| ML-KEM | 1,000 | 9,844 / 10,230 | 11,055 / 11,814 | 10,193 / 11,771 |
| X-Wing | 1,000 | 46,693 / 49,017 | 56,415 / 59,812 | 48,990 / 59,803 |

At 1,000 readers, p95 wall time for a miss was 11.46 / 60.75 ms and
for recovery including credential import 11.01 / 57.43 ms. Peak resident
bytes were 28,590,080 / 26,804,224 including setup and prior cases, not
isolated allocations. The JSON also retains samples for provisioning,
addition, delegation and revocation. X-Wing added 32 bytes per slot and
roughly quintupled opening time here. Neither result selects an algorithm.
