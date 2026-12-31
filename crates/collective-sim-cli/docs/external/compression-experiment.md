# When should the writer leave content alone?

This [DPC-2](../../../../docs/adrs/0036-private-saves-and-adaptive-compression.md#when-compression-helps)
development trial varies only lossless compression. No encryption, production
codec, durable identifier or change to the preview. Run from the repository
root. Keep reports temporary:

```sh
cargo build --locked --release -p collective-sim-cli --features compression-trial
target/release/collective-sim-cli compression-experiment \
  --case personal-web-tiny --seeds 1000 --output "$TMPDIR/tiny.json"
target/release/collective-sim-cli compression-experiment \
  --case personal-web --seeds 1000..=1004 --output "$TMPDIR/paired.json"
```

Use one release process at a time for real costs. Replace the public
hardware description with the actual machine. Use new output paths:

```sh
(
  set -e
  for codec in none zstd lz4 brotli; do
    target/release/collective-sim-cli filesystem-benchmark \
      --case personal-web --layout "$codec" --repeats 5 \
      --hardware 'Apple M5 Max 18 cores, 128 GiB, macOS 26.7.4' \
      --rustc "$(rustc --version)" --output "$TMPDIR/$codec.json"
  done
)
```

## Rules fixed before comparing

- Use the [flat layout](./filesystem-corpus.md#comparing-histories) throughout:
  inline through 4,096 bytes, otherwise fixed 1 MiB parts. Keep directories,
  manifests and any metadata carrying read keys uncompressed. Only inline
  contents and data leaves can enter the compressor. Work on one complete
  serialized entity at a time. Hash the actual stored object.
- Control first: `none`. Then Zstandard (`ruzstd` 0.9.1 Fastest with
  checksum), LZ4 (`lz4_flex` 1.0.1 block) and Brotli (`brotli` 9.1.6,
  quality 4, window bits 20). No external dictionaries. Each adaptive
  writer skips content below 128 bytes, JPEG and FLAC signatures, and
  middle 1,024-byte samples with at least 220 distinct byte values.
  No path, prior version, elapsed time or machine state enters that choice.
- Otherwise try one frame. Require **both 64 bytes and 5%** savings on
  the whole object, including the six-byte leaf envelope and codec header
  and the four extra bytes for decoded length. Below that, store `none`
  without the extra bytes. Codec errors are failures, never skips.
- At most 256 links, 1,048,601 decoded entity bytes, 1,048,607 stored
  bytes, a 2 MiB trial frame and a 1 MiB decoder window. Require exact
  output, one complete stream and no trailing bytes. No storage, rewrite
  or wire expansion or additional requests. Allow at most 5% plus 1 ms
  extra p95 virtual latency per seed, operation, cache phase and network.
- On the declared machine require peak process resident memory (RSS) at
  most 768 MiB. Per content object allow 1 ms CPU plus 50 ms/MiB to
  encode and 1 ms plus 20 ms/MiB to verify and decode. For an import or
  incremental edit including graph verification allow 20 ms plus
  150 ms/MiB of resulting logical files. Use nearest-rank p95 (maximum
  of 3 to 9 repetitions after one warmup). Missing counters cannot pass.
- Require the same public root **and complete reachable CID-to-byte map**
  across clean imports, edits, alternate orders and undos under each
  versioned policy. Reopen retained citations after editing. Never compare
  identifiers across policies. A correctness or resource failure
  disqualifies that arm. Check exit codes even when reports exist.
- Shortlist for further study only where both stored and cold wire bytes
  fall by at least 5% on each profile. Otherwise prefer `none`. These
  are experimental limits, **not** new scorecard thresholds. No gain
  claim without [ADR 0008](../../../../docs/adrs/0008-scorecard-for-evaluating-changes.md):
  safety, active floors, paired statistical and practical effects,
  disclosed costs and separate protected acceptance. Do not tune on Holdout.

## Pairing and reading the results

`compression_experiment` schema 1 starts with the exact
[personal web](./filesystem-experiment.md#personal-web) history, questions,
cache schedule and faults. Its media are seeded random **size controls**.
`personal_web_sha256` identifies that original workload. The last checkpoint,
`mixed`, adds a numbered journal and duplicate, random bytes and real
encodings of generated pictures, notes and motion. These are not personal
recordings. Motion JPEG is a stream of independent JPEG frames, not an
interframe codec. The larger case also seeks across the first MiB boundary
in the journal and Motion JPEG. See the [generator](../../src/filesystem/corpus/compression/media.rs).

- Hash the complete `workload` and `pairing` as compact sorted-key JSON
  without a newline. The latter binds `fixture_sha256` to the selected
  Smoke seeds, simulator, cohort and link profiles. Each seed runs twice;
  only one matching trace and result count. Match the local report's
  fixture, policy, `results.control_sha256` and link hashes to the arm.
- `control` records exact history checks, unsupported inputs, writer
  work and changes against the immediate parent. `storage` charges one
  copy per CID per snapshot and separately across all retained versions.
  Divide snapshot bytes by all logical file bytes, including duplicate
  names. `new_retained_bytes` can be zero even when an undo rewrote objects.
  The simulator requires draft CIDs. For `none`, independently build and
  verify the same sizes with [public v1](../../../../spec/formats/public-object-v1.md)
  from logical inputs in a test namespace. Require the complete multiset
  of raw lengths to match. This prices framing, not a durable filesystem.
- `unique_content` gives one path per distinct leaf. `attempted_bytes`
  includes framing or is null when skipped. `forced_bytes` comes from
  separately trying and round-tripping even skipped inputs, not extra
  work in the adaptive writer. A compressed frame includes the serialized
  prefix. Charge the surrounding header and size as overhead.
- Pair `profiles` by network, seed, target and phase.
  [Wire costs](./filesystem-experiment.md#reading-the-costs) include failures
  and retries. `read_amplification` divides whole decoded content bytes by
  useful bytes. `first_verified_bytes_ns` times a verified first playback
  window or completed range. Local-only timings and undefined ratios are
  null. `against_none` shows the two margin screens separately, never a
  combined score. Failed reads earn no bytes. A retained repeat must use
  no network. This does not simulate repair, publishing an edit or disk I/O.

## Development observations

The larger commands above, simulator 0.1.0, Rust 1.100.0 (`0ef1bc386`).
Hash prefixes: personal web `2c4442308593`, extended `a0dab3589643`,
pairing `fd33531c2dd7`. All four arms checked 105 supported requests
offline. The 257-name and 257-part probes excluded 11 requests per seed.
On **each** profile and arm the five seeds charged ten unavailable opens,
five corrupt replies and five retries. Do not use the censored video
boundary p95 as a successful seek time.

Bytes below include metadata. The edit columns count new objects against
the parent. The blog has an 8 KiB post; the mixed folder has 10,432,434
logical bytes including two names for the same 2,657,079-byte journal.

| Policy | Blog | Correction | Prepend | Mixed | All retained |
| --- | ---: | ---: | ---: | ---: | ---: |
| None | 8,829 | 8,756 | 8,788 | 7,777,172 | 48,790,186 |
| Zstandard | 739 | 668 | 689 | 5,418,328 | 46,398,965 |
| LZ4 | 716 | 647 | 677 | 5,525,360 | 46,505,926 |
| Brotli | 687 | 619 | 645 | 5,335,457 | 46,315,897 |

Cold journal opens, one per seed. Times are virtual p95 milliseconds
to the first verified MiB and to completion. Wire bytes per open were
identical on both profiles.

| Policy | Wire bytes | Direct first / full | Simulated Tor first / full |
| --- | ---: | ---: | ---: |
| None | 2,658,105 | 627.7 / 1,528.7 | 1,797.3 / 3,202.8 |
| Zstandard | 299,261 | 131.4 / 270.7 | 1,301.0 / 1,944.7 |
| LZ4 | 406,293 | 154.2 / 327.8 | 1,323.8 / 2,001.8 |
| Brotli | 216,390 | 113.3 / 226.5 | 1,282.9 / 1,900.5 |

On the machine above, first distinct 1 MiB journal part (`duplicate.txt`
sorts first). Median process CPU in microseconds; decimal MB/s from
total wall time. Encode includes serialization and framing. Decode includes
CID verification, decompression if selected, schema checks and copying
the result. RSS is the process high-water mark including setup, not
codec allocation. Tiny CPU samples can round to zero.

| Policy | Encode / decode CPU | Encode / decode MB/s | Correction CPU | Peak MB |
| --- | ---: | ---: | ---: | ---: |
| None | 314 / 2,089 | 3,315 / 494 | 69 | 298.9 |
| Zstandard | 2,486 / 1,262 | 420 / 797 | 51 | 294.8 |
| LZ4 | 631 / 667 | 1,679 / 1,559 | 29 | 293.3 |
| Brotli | 2,509 / 760 | 414 / 1,362 | 52 | 299.5 |

**Shortlist for another trial:** LZ4 for low text CPU and Brotli for
fewer text bytes. Zstandard also cleared both text margins but fell
between them on journal bytes and took more decode CPU here. Keep
**none** for the short index, photos, music, video and random data.
Forcing LZ4 expanded the JPEG by 248 bytes; forcing Brotli saved only
562 of 103,338. Every adaptive arm left the encoded media alone.
A 64 KiB Motion JPEG boundary seek still decoded 32 times the requested
bytes and sent 2,098,111 bytes. Compression does not fix that layout
cost. One host and five development seeds cannot qualify a default.
